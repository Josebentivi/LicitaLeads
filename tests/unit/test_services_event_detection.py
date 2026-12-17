# ruff: noqa: E501

import pytest

from app.services.event_detection import (
    CompanyReference,
    DocumentEvidence,
    EventDetector,
    EventType,
    ParticipantDetector,
    ParticipationRole,
    ReasonCategory,
    associate_company,
)
from app.services.event_detection.authority import nonaward_status
from app.services.event_detection.detector import event_act_excerpt

COMPANY = CompanyReference("company-1", "ABC Equipamentos Ltda.", "04.252.011/0001-10")


def test_detects_ineligibility_with_exact_company_and_evidence() -> None:
    evidence = DocumentEvidence(
        text=(
            "Item 4. A licitante ABC Equipamentos Ltda., CNPJ 04.252.011/0001-10, "
            "foi inabilitada por não apresentar a certidão exigida no item 8.3."
        ),
        page_number=12,
        source_url="https://example.gov.br/ata.pdf",
        document_type="ata_sessao",
    )
    events = EventDetector().detect(evidence, known_companies=[COMPANY])
    event = next(item for item in events if item.event_type is EventType.INELIGIBLE)
    assert event.company_external_id == "company-1"
    assert event.reason_category is ReasonCategory.MISSING_DOCUMENT
    assert event.evidence.page_number == 12
    assert event.confidence == 1.0
    assert not event.requires_manual_review


def test_ignores_edital_rules_and_negated_events() -> None:
    edital = DocumentEvidence(
        text="A licitante será inabilitada se não apresentar certidão.", document_type="edital"
    )
    assert EventDetector().detect(edital, known_companies=[COMPANY]) == []
    negated = DocumentEvidence(
        text="A empresa ABC Equipamentos Ltda. não foi inabilitada após a diligência.",
        document_type="ata",
    )
    assert not any(
        event.event_type is EventType.INELIGIBLE
        for event in EventDetector().detect(negated, known_companies=[COMPANY])
    )


def test_ambiguous_name_is_not_automatically_associated() -> None:
    companies = [
        CompanyReference("1", "Alpha Serviços Ltda.", None),
        CompanyReference("2", "Alpha Serviços S.A.", None),
    ]
    company, method, review = associate_company("Alpha Serviços foi inabilitada", companies)
    assert company is None
    assert method == "ambiguous_name"
    assert review


def test_detects_session_diligence_and_best_offer_events() -> None:
    evidence = DocumentEvidence(
        text=(
            "A empresa ABC Equipamentos Ltda., CNPJ 04.252.011/0001-10, "
            "foi convocada para diligencia e devera apresentar documentos no prazo de 2 horas. "
            "O detentor da melhor oferta e ABC Equipamentos Ltda. "
            "A sessao publica foi aberta."
        ),
        document_type="ata_de_sessao",
    )
    events = EventDetector().detect(evidence, known_companies=[COMPANY])
    types = {event.event_type for event in events}
    assert EventType.DILIGENCE_REQUESTED in types
    assert EventType.DOCUMENTATION_REQUESTED in types
    assert EventType.BEST_OFFER_DECLARED in types
    assert EventType.SESSION_OPENED in types
    diligence = next(event for event in events if event.event_type is EventType.DILIGENCE_REQUESTED)
    assert diligence.company_external_id == "company-1"


def test_participant_detection_and_structured_winner_do_not_invent_losers() -> None:
    evidence = DocumentEvidence(
        text="Item 3 - Licitante ABC Equipamentos Ltda., CNPJ 04.252.011/0001-10, vencedora.",
        document_type="termo_julgamento",
    )
    participants = ParticipantDetector().detect(evidence, known_companies=[COMPANY])
    assert len(participants) == 1
    assert participants[0].role is ParticipationRole.WINNER
    winner = ParticipantDetector.from_structured_winner(COMPANY, evidence, item_number="3")
    assert winner.role is ParticipationRole.WINNER
    assert winner.company_external_id == "company-1"


def test_participant_name_extraction_removes_document_labels() -> None:
    evidence = DocumentEvidence(
        text="Item 3 - Licitante ABC Equipamentos Ltda., CNPJ 04.252.011/0001-10, inabilitada.",
        document_type="ata",
    )
    participant = ParticipantDetector().detect(evidence)[0]
    assert participant.company_name == "ABC Equipamentos Ltda."


def test_document_type_confidence_folds_accents() -> None:
    from app.services.event_detection.detector import _document_base_confidence

    assert _document_base_confidence("Ata de Sess\u00e3o") == 0.96
    assert _document_base_confidence("Relat\u00f3rio de Sess\u00e3o") == 0.95
    assert _document_base_confidence("Decis\u00e3o de Recurso") == 0.92
    assert _document_base_confidence("Termo de Refer\u00eancia") == 0.0


def test_participant_detector_does_not_trust_negated_or_conditional_roles() -> None:
    evidence = DocumentEvidence(
        text=(
            "A empresa ABC Equipamentos Ltda., CNPJ 04.252.011/0001-10, "
            "nao foi declarada vencedora e podera ser inabilitada apos a analise."
        ),
        page_number=1,
        source_url="https://example.gov.br/ata.pdf",
        document_type="ata_sessao",
    )
    participants = ParticipantDetector().detect(evidence, known_companies=[COMPANY])

    assert len(participants) == 1
    assert participants[0].role is ParticipationRole.PARTICIPANT
    assert participants[0].status is None
    assert participants[0].requires_manual_review is True


@pytest.mark.parametrize(
    "sentence",
    [
        "não foi a vencedora",
        "a vencedora foi outra empresa",
        "não chegou a ser declarada vencedora",
        "caso seja vencedora, assinará o contrato",
        "não teve a proposta homologada",
        "requereu que sua proposta seja homologada",
        "alegou que a proposta da concorrente foi homologada",
        "questionou o valor adjudicado ao concorrente",
        "apresentou recurso contra a empresa declarada vencedora",
        "apresentou recurso contra o vencedor do item 1",
        "foi inabilitada e apresentou recurso contra o vencedor",
    ],
)
def test_award_requires_a_positive_decision_for_this_party(sentence: str) -> None:
    text = f"Licitante ABC Equipamentos Ltda., CNPJ {COMPANY.cnpj}, {sentence}."
    evidence = DocumentEvidence(text=text, document_type="ata")
    [participant] = ParticipantDetector().detect(evidence, known_companies=[COMPANY])
    assert participant.role is ParticipationRole.PARTICIPANT
    events = EventDetector().detect(evidence, known_companies=[COMPANY])
    types = {event.event_type for event in events}
    for kind in (EventType.WINNER_DECLARED, EventType.ADJUDICATED, EventType.HOMOLOGATED):
        assert kind not in types
        assert event_act_excerpt(kind, text, company=COMPANY) is None
    if "apresentou recurso" in sentence:
        assert EventType.APPEAL_SUBMITTED in types
    if "foi inabilitada" in sentence:
        assert EventType.INELIGIBLE in types
        assert participant.status == "ineligible"


@pytest.mark.parametrize(
    "sentence,role,kind",
    [
        ("foi declarada vencedora", ParticipationRole.WINNER, EventType.WINNER_DECLARED),
        ("sagrou-se vencedora", ParticipationRole.WINNER, EventType.WINNER_DECLARED),
        ("foi adjudicada", ParticipationRole.AWARDED, EventType.ADJUDICATED),
    ],
)
def test_direct_award_keeps_the_documented_role_and_event(sentence, role, kind) -> None:
    text = f"Licitante ABC Equipamentos Ltda., CNPJ {COMPANY.cnpj}, {sentence}."
    evidence = DocumentEvidence(text=text, document_type="ata")
    [participant] = ParticipantDetector().detect(evidence, known_companies=[COMPANY])
    assert participant.role is role
    assert event_act_excerpt(kind, text, company=COMPANY) == text


@pytest.mark.parametrize(
    "prefix,role",
    [
        ("Fornecedor vencedor:", ParticipationRole.WINNER),
        ("Item 1 adjudicado em favor da empresa", ParticipationRole.AWARDED),
        ("Licitante Empresa Vencedora Ltda.", ParticipationRole.PARTICIPANT),
    ],
)
def test_only_explicit_award_labels_before_cnpj_confirm_an_award(prefix, role) -> None:
    text = f"{prefix} ABC Equipamentos Ltda., CNPJ {COMPANY.cnpj}."
    evidence = DocumentEvidence(text=text, document_type="ata")
    [participant] = ParticipantDetector().detect(evidence)
    assert participant.role is role


@pytest.mark.parametrize(
    "status",
    ["NÃO HOMOLOGADO", "Não-adjudicada", "Sem vencedor", "Deserto", "Fracassado", "não informado"],
)
def test_negative_result_status(status: str) -> None:
    assert nonaward_status(status)


@pytest.mark.parametrize("status", [None, "Informado", "Homologado", "Cancelado", "Adjudicada"])
def test_other_result_status_preserves_its_own_lifecycle(status: str | None) -> None:
    assert not nonaward_status(status)


@pytest.mark.parametrize("detector", [ParticipantDetector(), EventDetector()])
def test_quotes_have_absolute_offsets_including_page_separator_and_indentation(detector) -> None:
    first = "Página anterior da ata.\n\n"
    act = f"Licitante ABC Equipamentos Ltda., CNPJ {COMPANY.cnpj}, apresentou recurso."
    page = "Cabeçalho\r\n  " + "Registro da sessão. " * 20 + act + "   \n"
    full_text = first + page
    evidence = DocumentEvidence(
        text=page,
        document_type="ata",
        start_offset=len(first),
        end_offset=len(full_text),
        page_number=2,
        locator="page:2",
    )
    [finding] = detector.detect(evidence, known_companies=[COMPANY])
    quote = finding.evidence
    assert act in quote.text
    assert quote.page_number == 2 and quote.locator == "page:2"
    assert full_text[quote.start_offset : quote.end_offset] == quote.text
