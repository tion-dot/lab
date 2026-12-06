from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
INTERIM = ROOT / "data" / "interim"
PROCESSED = ROOT / "data" / "processed"
LOGS = ROOT / "logs"

YEARS = tuple(range(2022, 2027))
SNAPSHOT = "20261106"
CHUNK_SIZE = 50_000
DEBUG_SIZE = 200_000

FIELDS = {
    "contract_transaction_unique_key": ("string", "Уникальный ключ транзакции"),
    "contract_award_unique_key": ("string", "Ключ контракта, общий для его транзакций"),
    "award_id_piid": ("string", "Номер контракта PIID, может содержать начальные нули"),
    "modification_number": ("string", "Код модификации, содержит буквы и начальные нули"),
    "action_date": ("date", "Дата транзакции"),
    "action_date_fiscal_year": ("Int16", "Финансовый год транзакции"),
    "last_modified_date": ("datetime", "Дата и время последнего изменения записи"),
    "awarding_agency_code": ("category", "Код ведомства, заключившего контракт"),
    "awarding_agency_name": ("string", "Название ведомства"),
    "recipient_uei": ("string", "Идентификатор получателя Unique Entity ID"),
    "recipient_name": ("string", "Наименование получателя"),
    "award_type_code": ("category", "Код типа контракта"),
    "award_type": ("string", "Название типа контракта"),
    "primary_place_of_performance_state_code": ("category", "Код штата исполнения"),
    "federal_action_obligation": ("decimal(20,2)", "Изменение обязательства в долларах США"),
    "number_of_offers_received": ("Int32", "Число полученных предложений"),
    "transaction_description": ("string", "Описание транзакции"),
}
COLUMNS = tuple(FIELDS)
MONEY = "federal_action_obligation"
AGENCY = "awarding_agency_code"
KEY = "contract_transaction_unique_key"
DESCRIPTION = "transaction_description"
FISCAL_YEAR = "action_date_fiscal_year"
MISSING = ("", "-", "--", "N/A", "NULL", "NONE", "NOT AVAILABLE", "NOT REPORTED",
           "NO DATA", "НЕТ ДАННЫХ", "1900-01-01", "0000-00-00", "9999-12-31")

ALIASES = {
    "unique_transaction_id": KEY,
    "generated_unique_award_id": "contract_award_unique_key",
    "prime_award_transaction_description": DESCRIPTION,
    "last_modified": "last_modified_date",
}
