"""근거로 구간 초안·사건 종합을 작성하고 호출자의 지적으로 수정안을 만든다.

수집(``evidence_collection/collector.py``)과 리포트 작성이 갈라져 있는
이유는 Analysis SubAgent가 모델에게 그 둘을 **따로** 고르게 하기 때문이다.
한 덩어리로 묶여 있으면 "근거는 이미 모았으니 리포트만 다시 쓴다"가 표현되지
않고, 다시 쓸 때마다 데이터소스 조회 비용이 함께 든다.

검증과 수정 횟수 결정은 호출자의 책임이다.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable
from datetime import datetime
from functools import partial

from cluster_doctor.exceptions import LlmApiError, LlmResponseError
from cluster_doctor.incident_analysis_agent.agent.runtime.llm_call_log import llm_label
from cluster_doctor.incident_analysis_agent.datasource.clickhouse.node_metric import DEFAULT_THRESHOLDS, NodeMetricThresholds
from cluster_doctor.incident_analysis_agent.model.analysis_contract import LogAnalysisRequest
from cluster_doctor.incident_analysis_agent.model.evidence import Evidence
from cluster_doctor.incident_analysis_agent.model.report import LogAnalysisReport
from cluster_doctor.incident_analysis_agent.model.observations import Observations
from cluster_doctor.incident_analysis_agent.service.report_generation.analysis_context import build_analysis_context
from cluster_doctor.incident_analysis_agent.service.observation.builder import ObservationBuilder
from cluster_doctor.incident_analysis_agent.service.report_generation.previous_incident import previous_incident_digest
from cluster_doctor.incident_analysis_agent.service.report_generation.prompts import (
    build_analysis_prompt,
    build_incident_synthesis_messages,
    build_incident_review_messages,
    build_revision_prompt,
    INCIDENT_EDITABLE_FIELDS,
    _INCIDENT_REVIEW_INSTRUCTIONS,
    _INCIDENT_REVISION_INSTRUCTIONS,
)
from cluster_doctor.incident_analysis_agent.service.report_generation.schema import (
    DraftReport,
    parse_draft,
)
from cluster_doctor.incident_analysis_agent.service.report_generation.wiki_refs import (
    keep_known_wiki_refs,
)
from cluster_doctor.wiki_investigation_agent.agent.findings import WikiFindings
from cluster_doctor.incident_analysis_agent.agent.runtime.litellm_client import complete

_logger = logging.getLogger(__name__)


def _incident_response_format() -> dict:
    """중첩이 큰 provider schema 없이 JSON 문법만 제한한다."""
    return {"type": "json_schema", "json_schema": {
        "name": "incident_report_object",
        "schema": {"type": "object", "additionalProperties": True},
    }}


def _with_carried_title(text: str, title: str) -> object:
    """교정·재수정 응답이 생략한 title을 직전 판본 값으로 채운다.

    title은 이번 단계가 새로 판단하는 본문이 아니라 직전 판본이 이미 정한 값이다. 빈 문자열도
    생략으로 본다 — 빈 제목이 좋은 제목을 덮으면 안 된다. 모델이 빠뜨렸다고 사건 전체 종합을
    버리면 운영자는 관측값만 남은 리포트를 받는다. 판단 본문(summary·root_causes 등)은 채우지
    않으므로 그쪽 누락은 계속 검증에서 실패한다. JSON 객체가 아니면 그대로 돌려줘 검증이
    실패하게 한다.
    """
    data = json.loads(text)
    if isinstance(data, dict) and not str(data.get("title") or "").strip():
        data["title"] = title
    return data


class ReportWriter:
    """구간 초안·사건 종합·교정을 호출한다. 검증 반복은 호출자가 관리한다."""

    def __init__(self, *, call_llm: Callable[..., str],
                 metric_thresholds: NodeMetricThresholds = DEFAULT_THRESHOLDS) -> None:
        self._call_llm = call_llm
        self._thresholds = metric_thresholds

    def draft_report(
        self,
        request: LogAnalysisRequest,
        evidence: list[Evidence],
        state: ObservationBuilder,
    ) -> DraftReport:
        """모든 근거를 놓고 원인을 묻는다. 실패하면 빈 초안.

        근거가 하나도 없으면 부르지 않는다. 빈 목록을 주고 "원인을 찾으라"는
        호출은 비용만 들고, 그 답은 근거 없는 산문이 된다.
        """
        if not evidence:
            _logger.info("[subagent] 근거가 없어 원인 분석을 건너뛴다")
            return DraftReport()

        window = request.analysis_window
        prompt = build_analysis_prompt(
            cluster=request.cluster,
            window_label=(
                f"{window.start:%Y-%m-%d %H:%M} ~ {window.end:%H:%M} KST"
            ),
            analysis_goal=request.analysis_goal,
            evidence=evidence,
            observation_summary=state.summary_for_prompt(),
            candidates_for_prompt=state.candidates_for_prompt(),
            prior_summary=self._prior_summary(request.prior_report, request.previous_incident_report),
            gaps=tuple(state.gaps),
            analysis_context=build_analysis_context(state.to_observations(), evidence, thresholds=self._thresholds),
        )
        try:
            with llm_label("report_draft"):
                text = self._call_llm(
                    [{"role": "user", "content": prompt}],
                    response_format=DraftReport,
                )
        except (LlmApiError, LlmResponseError) as exc:
            _logger.error("[subagent] 원인 분석 실패: %s", exc)
            state.mark_gap(f"원인 분석 호출이 실패했다: {exc}")
            return DraftReport()
        return parse_draft(text)

    def draft_incident(self, *, incident_id: str, cluster: str,
                       window_reports: list[LogAnalysisReport],
                       observations: Observations, evidence: list[Evidence],
                       onset: datetime | None = None,
                       wiki: WikiFindings | None = None,
                       previous_incident: LogAnalysisReport | None = None,
                       ) -> LogAnalysisReport:
        """이 호출 안에서는 추가 fetch나 agent loop 없이, 보존된 incident 사실을 요약한다.

        ``wiki``는 위키 조사 에이전트가 열어 고른 패턴이다. 지식 근거이며 관측이 아니다.
        초안·교정 프롬프트에 같은 조사 결과를 싣고, ``wiki_ref``는 그 패턴 id로만 남긴다.
        """
        from cluster_doctor.incident_analysis_agent.service.report_generation.schema import IncidentDraftReport
        from cluster_doctor.incident_analysis_agent.model.time_range import TimeRange
        spans = [*observations.requested,
                 *((r.analyzed_from, r.analyzed_to) for r in window_reports)]
        start, end = min(a for a, _ in spans), max(b for _, b in spans)
        # 이전 구간의 진단 문장은 최종 모델을 근거 없는 주장에 고정시킨다.
        # 구간 범위만 넘기고 진단은 누적 사실로 새로 내리게 한다.
        previous = [{
            "from": r.analyzed_from.isoformat(), "to": r.analyzed_to.isoformat(),
        } for r in window_reports]
        previous_json = json.dumps({"windows": previous}, ensure_ascii=False)
        if len(previous_json) > 12000:
            raise ValueError("구간별 범위 입력이 종합 예산을 초과했다")
        wiki = wiki or WikiFindings()
        wiki_block = wiki.as_prompt_block()
        messages = build_incident_synthesis_messages(
            cluster=cluster, analyzed_from=start, analyzed_to=end,
            previous_windows_json=previous_json,
            analysis_context=build_analysis_context(
                observations, evidence, max_chars=40000 - len(wiki_block),
                thresholds=self._thresholds, onset=onset),
            wiki_findings=wiki_block, onset=onset,
            previous_incident=previous_incident_digest(previous_incident) if previous_incident else "",
        )
        if sum(len(message['content']) for message in messages) > 60000:
            raise ValueError("사건 종합 입력이 예산을 초과했다")
        with llm_label("incident_synthesis"):
            # provider 문법 제한이 있어 스키마는 작게 두고, 전체 DTO 검증은 아래에서 한다.
            text = self._call_llm(messages, response_format=_incident_response_format())
        # 형식이 깨진 종합 결과가 빈 성공 리포트로 조용히 넘어가면 안 된다.
        draft = IncidentDraftReport.model_validate_json(text)
        if not draft.summary.strip():
            raise ValueError("사건 종합 응답에 요약이 없다")
        editable = draft.model_dump_json(include=INCIDENT_EDITABLE_FIELDS)
        context_budget = min(40000, 60000 - len(editable) - len(_INCIDENT_REVIEW_INSTRUCTIONS) - len(wiki_block) - 500)
        if context_budget < 1000:
            raise ValueError("사건 교정 입력이 예산을 초과했다")
        review_messages = build_incident_review_messages(
            analyzed_from=start, analyzed_to=end, draft_json=editable,
            analysis_context=build_analysis_context(
                observations, evidence, max_chars=context_budget,
                thresholds=self._thresholds, onset=onset),
            wiki_findings=wiki_block, onset=onset,
        )
        if sum(len(message['content']) for message in review_messages) > 60000:
            raise ValueError("사건 교정 입력이 예산을 초과했다")
        with llm_label("incident_review"):
            reviewed = self._call_llm(review_messages, response_format=_incident_response_format())
        draft = IncidentDraftReport.model_validate(_with_carried_title(reviewed, draft.title))
        if not draft.summary.strip():
            raise ValueError("사건 교정 응답에 요약이 없다")
        first = window_reports[0]
        report = draft.to_domain(
            incident_id=incident_id,
            window=TimeRange(first.analyzed_from, first.analyzed_to),
            evidence_refs=tuple(e.evidence_id for e in evidence),
        ).model_copy(update={"analyzed_from": start, "analyzed_to": end})
        return keep_known_wiki_refs(report, wiki.known_ids)

    @staticmethod
    def _prior_summary(
        prior_report: LogAnalysisReport | None,
        previous_incident: LogAnalysisReport | None = None,
    ) -> str:
        """같은 Incident의 앞선 리포트 요약과 세션의 이전 incident 요약.

        **전문을 싣지 않는다.** 앞선 분석의 결론 한 문단이면 이번 구간을 어떤
        물음으로 볼지 정하는 데 충분하고, 전문을 실으면 호출마다 리포트가 하나씩
        더 붙어 Context가 분석 횟수만큼 불어난다.
        """
        parts: list[str] = []
        if previous_incident is not None:
            parts.append("이전 incident: " + previous_incident_digest(previous_incident))
        if prior_report is not None:
            questions = "; ".join(prior_report.unresolved_questions[:3])
            parts.append(
                f"[{prior_report.analyzed_from:%H:%M}~{prior_report.analyzed_to:%H:%M}] "
                f"{prior_report.summary}"
                + (f" 미해결: {questions}" if questions else "")
            )
        return "\n".join(parts)

    def revise_report(
        self,
        report: LogAnalysisReport,
        issues: tuple[str, ...],
        evidence: list[Evidence],
        *, observations: Observations | None = None,
        incident_final: bool = False,
        onset: datetime | None = None,
    ) -> LogAnalysisReport | None:
        system = ([{"role": "system", "content": _INCIDENT_REVISION_INSTRUCTIONS}]
                  if incident_final else [])
        # context를 뺀 기본 길이를 먼저 재서, 남은 예산 안에서만 context를 채운다.
        base = len(build_revision_prompt(report=report, issues=issues, evidence=evidence,
            analysis_context="", incident_final=incident_final, onset=onset))
        context_budget = min(40000, 60000 - base - sum(len(m['content']) for m in system) - 500)
        if context_budget < 1000:
            _logger.warning("수정 입력이 예산을 초과해 기존 보고서를 보존한다")
            return None
        prompt = build_revision_prompt(report=report, issues=issues, evidence=evidence,
            analysis_context=build_analysis_context(
                observations or Observations(), evidence, max_chars=context_budget,
                thresholds=self._thresholds, onset=onset),
            incident_final=incident_final, onset=onset)
        messages = system + [{"role": "user", "content": prompt}]
        if sum(len(message['content']) for message in messages) > 60000:
            _logger.warning("수정 입력이 예산을 초과해 기존 보고서를 보존한다")
            return None
        try:
            with llm_label("report_revision"):
                text = self._call_llm(
                    messages,
                    response_format=_incident_response_format() if incident_final else DraftReport,
                )
        except (LlmApiError, LlmResponseError) as exc:
            _logger.warning("[subagent] revision 호출 실패: %s", exc)
            return None
        from cluster_doctor.incident_analysis_agent.model.time_range import split_span

        try:
            from cluster_doctor.incident_analysis_agent.service.report_generation.schema import IncidentDraftReport
            draft_type = IncidentDraftReport if incident_final else DraftReport
            draft = draft_type.model_validate(_with_carried_title(text, report.title))
            if not draft.summary.strip():
                return None
        except Exception:
            _logger.warning("revision 응답을 읽지 못해 기존 보고서를 보존한다")
            return None
        return draft.to_domain(
            incident_id=report.incident_id,
            window=split_span(report.analyzed_from, report.analyzed_to)[0],
            evidence_refs=report.evidence_refs,
        ).model_copy(update={
            "analyzed_from": report.analyzed_from,
            "analyzed_to": report.analyzed_to,
        })

    @staticmethod
    def summary_for_supervisor(report: LogAnalysisReport, state: ObservationBuilder) -> str:
        """Main Agent에 줄 요약. 검증 미통과 시 근거 수와 검증 상태만 반환한다."""
        from cluster_doctor.incident_analysis_agent.model.report import VerificationStatus
        if report.verification_status != VerificationStatus.PASSED:
            return f"근거 {len(report.evidence_refs)}건, 분석 해석 {report.verification_status.value}."
        parts = [report.summary or "(요약 없음)"]
        if report.root_causes:
            cause = report.root_causes[0]
            parts.append(f"원인 후보: {cause.statement}")
        if report.unresolved_questions:
            parts.append("미해결: " + "; ".join(report.unresolved_questions[:3]))
        if state.gaps:
            parts.append(f"확보하지 못한 근거 {len(state.gaps)}건")
        return " / ".join(parts)


def build_structured_call(
    *, provider: str, model: str, api_key: str, api_base: str | None = None
) -> Callable[..., str]:
    """provider/model/api_key/api_base를 한 번 묶어 둔 호출자를 만든다.

    이 계층 아래(워크플로 노드, Validator, ReportWriter)는 누구에게 묻는지
    모른다 — 그 결정은 조립 시점에 한 번만 이뤄진다.
    """
    return partial(
        _structured_call,
        provider=provider,
        model=model,
        api_key=api_key,
        api_base=api_base,
    )


def _structured_call(
    messages: list[dict],
    *,
    provider: str,
    model: str,
    api_key: str,
    api_base: str | None = None,
    response_format=None,
) -> str:
    return complete(
        messages=messages,
        provider=provider,
        model=model,
        api_key=api_key,
        response_format=response_format,
        api_base=api_base,
    )
