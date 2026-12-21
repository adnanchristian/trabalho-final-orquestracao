"""Gera apresentacao-medallion.pptx (slides curtos do pitch)."""

from __future__ import annotations

from pathlib import Path

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.text import PP_ALIGN
from pptx.util import Inches, Pt


OUT = Path(__file__).resolve().parent / "apresentacao-medallion.pptx"

SLIDES: list[tuple[str, list[str]]] = [
    (
        "Arquitetura Medalhão com Airflow",
        [
            "Trabalho Final — Orquestração de Workflow",
            "Adnan Christian · Matrícula 1693571",
            "Bronze → Silver → Gold · E-commerce analytics",
        ],
    ),
    (
        "Problema",
        [
            "Painel diário de catálogo e receita estimada",
            "Cron/script: falhas opacas e dados duplicados",
            "Falta de camadas claras (bruto × limpo × KPI)",
        ],
    ),
    (
        "Solução",
        [
            "Apache Airflow orquestra o pipeline diário",
            "PostgreSQL com schemas bronze / silver / gold",
            "FakeStore API + seed local (demo offline)",
        ],
    ),
    (
        "Arquitetura Medalhão",
        [
            "Bronze: JSON bruto + source_mode (api|seed)",
            "Silver: produtos e cart_items tipados",
            "Gold: category_metrics + daily_kpis (UPSERT)",
        ],
    ),
    (
        "Requisitos demonstrados",
        [
            "Schedule 07:00 America/Sao_Paulo",
            "Retries + backoff na ingestão",
            "Idempotência (re-run não duplica Gold)",
            "Tasks modulares (TaskGroups)",
            "Persistência Postgres + UI Airflow",
        ],
    ),
    (
        "Demo ao vivo",
        [
            "1. docker compose up --build -d",
            "2. UI http://localhost:8088 → trigger DAG",
            "3. SELECT em gold.daily_kpis",
            "4. Re-trigger → mesma contagem (idempotência)",
        ],
    ),
    (
        "Decisões técnicas",
        [
            "Docker Compose = stack reprodutível",
            "LocalExecutor = entrega individual enxuta",
            "Schemas + UNIQUE + ON CONFLICT",
            "Fallback seed = resiliência offline",
        ],
    ),
    (
        "Obrigado",
        [
            "Adnan Christian — 1693571",
            "Repo + README em português",
            "Perguntas?",
        ],
    ),
]


def style_run(run, size: int, bold: bool = False) -> None:
    run.font.size = Pt(size)
    run.font.bold = bold
    run.font.color.rgb = RGBColor(0x1A, 0x1A, 0x2E)
    run.font.name = "Calibri"


def add_slide(prs: Presentation, title: str, bullets: list[str]) -> None:
    layout = prs.slide_layouts[6]  # blank
    slide = prs.slides.add_slide(layout)

    # Fundo suave
    bg = slide.shapes.add_shape(
        1,  # MSO_SHAPE.RECTANGLE
        Inches(0),
        Inches(0),
        Inches(13.333),
        Inches(7.5),
    )
    bg.fill.solid()
    bg.fill.fore_color.rgb = RGBColor(0xF7, 0xF5, 0xF2)
    bg.line.fill.background()

    # Barra lateral
    bar = slide.shapes.add_shape(
        1,
        Inches(0),
        Inches(0),
        Inches(0.25),
        Inches(7.5),
    )
    bar.fill.solid()
    bar.fill.fore_color.rgb = RGBColor(0x0F, 0x6E, 0x56)
    bar.line.fill.background()

    title_box = slide.shapes.add_textbox(Inches(0.7), Inches(0.45), Inches(12), Inches(1))
    tf = title_box.text_frame
    tf.clear()
    p = tf.paragraphs[0]
    run = p.add_run()
    run.text = title
    style_run(run, 32, bold=True)

    body = slide.shapes.add_textbox(Inches(0.7), Inches(1.7), Inches(11.5), Inches(5))
    tf = body.text_frame
    tf.word_wrap = True
    tf.clear()
    for i, line in enumerate(bullets):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.level = 0
        p.space_after = Pt(12)
        run = p.add_run()
        run.text = f"•  {line}"
        style_run(run, 22)


def main() -> None:
    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)
    for title, bullets in SLIDES:
        add_slide(prs, title, bullets)
    prs.save(OUT)
    print(f"Gerado: {OUT}")


if __name__ == "__main__":
    main()
