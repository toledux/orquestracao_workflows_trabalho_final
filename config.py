import os


# Banco PostgreSQL
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "postgres")
POSTGRES_DB = os.getenv("POSTGRES_DB", "warehouse")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))

DB_DSN = (
    f"dbname={POSTGRES_DB} "
    f"user={POSTGRES_USER} "
    f"password={POSTGRES_PASSWORD} "
    f"host={POSTGRES_HOST} "
    f"port={POSTGRES_PORT}"
)

# World Bank API v2 (publica, sem API key)
WB_BASE_URL = "https://api.worldbank.org/v2"
WB_COUNTRIES = os.getenv("WB_COUNTRIES", "BRA;ARG;CHL;COL;MEX;PER")
WB_INDICATORS = os.getenv(
    "WB_INDICATORS",
    "NY.GDP.MKTP.CD;SP.POP.TOTL;FP.CPI.TOTL.ZG;SL.UEM.TOTL.ZS;NY.GDP.PCAP.CD",
)
WB_DATE_RANGE = os.getenv("WB_DATE_RANGE", "2016:2024")
WB_PER_PAGE = int(os.getenv("WB_PER_PAGE", "200"))
WB_TIMEOUT_SECONDS = int(os.getenv("WB_TIMEOUT_SECONDS", "30"))

# Prefect
PREFECT_WORK_POOL = os.getenv("PREFECT_WORK_POOL", "worldbank_work_pool")
FLOW_CRON = os.getenv("FLOW_CRON", "0 6 15 * *")
FLOW_TIMEZONE = os.getenv("FLOW_TIMEZONE", "America/Sao_Paulo")


def separar_janela_anos(date_range: str) -> tuple[int, int]:
    """Converte '2015:2025' (ou '2025') em (ano_inicio, ano_fim)."""
    partes = [p.strip() for p in date_range.split(":") if p.strip()]
    if len(partes) == 1:
        ano = int(partes[0])
        return ano, ano
    if len(partes) == 2:
        inicio, fim = int(partes[0]), int(partes[1])
        if inicio > fim:
            raise ValueError(f"Janela de anos invalida (inicio > fim): {date_range}")
        return inicio, fim
    raise ValueError(f"Formato invalido (esperado YYYY:YYYY): {date_range}")
