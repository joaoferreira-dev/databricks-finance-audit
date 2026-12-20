# Databricks notebook source
# MAGIC %md
# MAGIC # Fase 0 — Gerador de Dados Sintéticos (Com Sujeira Controlada)
# MAGIC Gera arquivos NDJSON (JSON Lines) simulando transações e notas fiscais reais,
# MAGIC com duplicatas, formatos de data mistos, valores inválidos/outliers e descrições bagunçadas.
# MAGIC
# MAGIC Pode ser executado no Databricks (gravando no Volume UC) ou localmente via CLI.

# COMMAND ----------
import argparse
import json
import os
import random
from datetime import date, timedelta
from pathlib import Path

try:
    from faker import Faker
    _FAKER = Faker("pt_BR")
except ImportError:
    _FAKER = None


UFS_VALIDAS = ["SP", "RJ", "MG", "PR", "SC", "RS", "BA", "DF", "PE", "CE"]
TIPOS_DOC_SUJOS = ["NF-e", "nf-e", "NFS-e", "NFS-E", "Recibo", "recibo", "BOLETO", None]

TEMPLATES_DESCRICAO = [
    # Infraestrutura Cloud
    ("PGTO NF {nf} AWS CLOUD SERV BR - COMPUTE EC2/S3 - ISS RET 5%", 850.0, 9500.0),
    ("FATURA GCP GOOGLE CLOUD PLATAFORMA {mes}/2026 - INFRA", 1200.0, 14000.0),
    ("AZURE MICROSOFT SERV NUVEM NFSE {nf} - CREDITO PROD", 900.0, 11000.0),
    # Software / SaaS
    ("ASSINATURA LICENCA DATABRICKS WORKSPACE ENTERPRISE NF {nf}", 3500.0, 22000.0),
    ("PGTO SLACK TECH INC SAAS MENSAL - REF {mes}/2026", 450.0, 3200.0),
    ("GITHUB ENTERPRISE CLOUD LICENCAS DEV - FAT {nf}", 600.0, 4800.0),
    # Servicos Contabeis
    ("HONORARIOS CONTABEIS MENSAIS CONTABILIDADE ALFA LTDA NFSE {nf} ISS 2%", 1800.0, 6500.0),
    ("SERV AUDITORIA FISCAL EXTERNA BDO/KPMG REF TRIMESTRE - IRRF 1.5%", 4000.0, 18000.0),
    # Impostos / Taxas
    ("GUIA DARF PIS/COFINS APURACAO {mes}/2026 COD 2172", 2500.0, 19000.0),
    ("PAGTO ISS RETIDO PREF MUN SAO PAULO - GUIA {nf}", 350.0, 4200.0),
    ("TAXA ALVARA FUNCIONAMENTO ANUAL - SEFAZ {uf}", 280.0, 1900.0),
    # Logistica
    ("FRETE RODOVIARIO CORREIOS/JADLOG CTE {nf} ENTREGA SP-RJ", 180.0, 2900.0),
    ("TRANSPORTE CARGA FRACIONADA BRASPRESS NF {nf} ICMS 12%", 420.0, 5600.0),
    # Casos potencialmente anômalos para a IA sinalizar
    ("RECIBO AVULSO CONSULTORIA DIVERSA - SEM NF - PAGTO URGENTE PIX", 9500.0, 45000.0),
    ("REEMBOLSO DESPESA VIAGEM DIRETORIA SEM COMPROVANTE FISCAL", 4800.0, 24000.0),
    ("PGTO DUPLICADO REF NF {nf} FORNECEDOR NAO CADASTRADO - VERIFICAR", 3200.0, 16000.0),
]


def _random_cnpj(rng: random.Random, valid_format: bool = True) -> str:
    if _FAKER is not None and valid_format:
        raw = _FAKER.cnpj()
        return raw if rng.random() < 0.6 else "".join(ch for ch in raw if ch.isdigit())
    digits = "".join(str(rng.randint(0, 9)) for _ in range(14))
    if not valid_format:
        return digits[: rng.choice([8, 11, 13])]
    if rng.random() < 0.5:
        return f"{digits[:2]}.{digits[2:5]}.{digits[5:8]}/{digits[8:12]}-{digits[12:]}"
    return digits


def _format_dirty_date(d: date, rng: random.Random) -> str | None:
    roll = rng.random()
    if roll < 0.45:
        return d.strftime("%Y-%m-%d")
    if roll < 0.85:
        return d.strftime("%d/%m/%Y")
    if roll < 0.94:
        return d.strftime("%d-%m-%Y")
    if roll < 0.97:
        return "32/13/2026"  # Data impossível -> deve ir para quarentena
    return None  # Nulo -> deve ir para quarentena


def _format_dirty_value(val: float, rng: random.Random) -> str | None:
    roll = rng.random()
    if roll < 0.03:
        return "N/A"  # Irrecuperável -> quarentena
    if roll < 0.05:
        return None  # Nulo -> quarentena
    if roll < 0.10:
        val = -abs(val)  # Negativo -> flag VALOR_NEGATIVO
    elif roll < 0.15:
        val = round(val * 12.0, 2)  # Outlier extremo -> flag VALOR_OUTLIER

    if rng.random() < 0.55:
        # Formato brasileiro: 1.250,50
        formatted = f"{val:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
        return formatted
    return f"{val:.2f}"


def generate_batch(
    batch_number: int,
    num_records: int,
    seed: int = 42,
    previous_batch_path: Path | None = None,
) -> list[dict]:
    rng = random.Random(seed + batch_number * 1000)
    base_date = date(2026, 10, 1)
    records: list[dict] = []

    start_id = (batch_number - 1) * 1000 + 1
    for i in range(num_records):
        tx_num = start_id + i
        tx_id = None if (i > 0 and i % 37 == 0) else f"TX-{tx_num:05d}"
        uf = rng.choice(UFS_VALIDAS) if rng.random() > 0.06 else None
        tpl, low, high = rng.choice(TEMPLATES_DESCRICAO)
        dt = base_date + timedelta(days=rng.randint(0, 75))
        mes = f"{dt.month:02d}"
        nf = rng.randint(1000, 9999)
        desc = tpl.format(nf=nf, mes=mes, uf=uf or "SP")
        if rng.random() < 0.3:
            desc = f"  {desc.lower()}   "  # Espaços extras e caixa mista

        val = round(rng.uniform(low, high), 2)
        cnpj_valid = rng.random() > 0.08

        records.append(
            {
                "tx_id": tx_id,
                "data_emissao": _format_dirty_date(dt, rng),
                "cnpj_emitente": _random_cnpj(rng, valid_format=cnpj_valid),
                "descricao_bruta": desc,
                "valor_bruto": _format_dirty_value(val, rng),
                "tipo_doc": rng.choice(TIPOS_DOC_SUJOS),
                "uf": uf.lower() if (uf and rng.random() < 0.35) else uf,
            }
        )

    # Injeção determinística de duplicata intra-lote (mesmo tx_id dentro do arquivo)
    if len(records) >= 5:
        dup = dict(records[2])
        dup["tx_id"] = records[2]["tx_id"] or f"TX-{start_id + 2:05d}"
        records[2]["tx_id"] = dup["tx_id"]
        records.append(dup)

    # Se houver lote anterior, injeta 1 duplicata idêntica e 1 atualização de valor
    # para validar o MERGE INTO (sem update desnecessário vs. update real)
    if previous_batch_path and previous_batch_path.exists():
        prev_rows = [
            json.loads(line)
            for line in previous_batch_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        valid_prev = [
            r for r in prev_rows
            if r.get("tx_id") and r.get("data_emissao") not in (None, "32/13/2026")
            and r.get("valor_bruto") not in (None, "N/A")
        ]
        if len(valid_prev) >= 2:
            # (a) Duplicata exata do lote anterior (não deve alterar record_hash)
            records.append(dict(valid_prev[0]))
            # (b) Mesmo tx_id com valor corrigido (deve disparar UPDATE na Silver e reavaliação na Gold)
            updated_row = dict(valid_prev[1])
            updated_row["valor_bruto"] = "7.777,77"
            updated_row["descricao_bruta"] = (
                f"{updated_row['descricao_bruta']} [VALOR RETIFICADO LOTE {batch_number}]"
            )
            records.append(updated_row)

    return records


def save_ndjson(records: list[dict], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as f:
        for rec in records:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def _run_in_databricks() -> bool:
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


if __name__ == "__main__":
    if _run_in_databricks():
        dbutils.widgets.text("catalog", "dev_auditoria_financeira")  # type: ignore[name-defined]
        dbutils.widgets.text("batch_number", "1")  # type: ignore[name-defined]
        dbutils.widgets.text("num_records", "100")  # type: ignore[name-defined]
        catalog = dbutils.widgets.get("catalog")  # type: ignore[name-defined]
        batch_num = int(dbutils.widgets.get("batch_number"))  # type: ignore[name-defined]
        num_recs = int(dbutils.widgets.get("num_records"))  # type: ignore[name-defined]
        vol_dir = Path(f"/Volumes/{catalog}/bronze/raw_transacoes")
        out_file = vol_dir / f"lote_{batch_num:03d}.json"
        prev_file = vol_dir / f"lote_{batch_num - 1:03d}.json" if batch_num > 1 else None
        data = generate_batch(batch_num, num_recs, previous_batch_path=prev_file)
        save_ndjson(data, out_file)
        print(f"Lote {batch_num:03d} salvo com {len(data)} registros em: {out_file}")
    else:
        parser = argparse.ArgumentParser(description="Gerador sintético de transações financeiras")
        parser.add_argument("--batch-number", type=int, default=1)
        parser.add_argument("--num-records", type=int, default=100)
        parser.add_argument("--output-dir", type=str, default="sample_data")
        parser.add_argument("--previous-batch", type=str, default=None)
        args = parser.parse_args()

        out_file = Path(args.output_dir) / f"lote_{args.batch_number:03d}.json"
        prev_path = Path(args.previous_batch) if args.previous_batch else None
        data = generate_batch(args.batch_number, args.num_records, previous_batch_path=prev_path)
        save_ndjson(data, out_file)
        print(f"Lote {args.batch_number:03d} gerado com {len(data)} registros em: {out_file}")
