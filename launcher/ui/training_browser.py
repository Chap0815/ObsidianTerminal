"""Training renderer shared with the dashboard, without opening its data sources."""
import html

from launcher.ui.training_presenter import training_status_cards


def render_training_status(status, *, streamlit_api=None, section_renderer=None):
    if streamlit_api is None:
        import streamlit as streamlit_api
    title = "Training & model readiness"
    if section_renderer is None:
        streamlit_api.markdown(
            '<div class="section-title">'+html.escape(title, quote=True)+'</div>',
            unsafe_allow_html=True)
    else:
        section_renderer(title)
    streamlit_api.caption("Research evidence · Bot SIM/LIVE modes remain separate from model approval.")
    cells = ['<div class="research-grid">']
    section = None
    for card in training_status_cards(status):
        if card.get("section") and card["section"] != section:
            section = card["section"]
            cells.append('</div><h3 class="research-section">'
                + html.escape(section, quote=True)+'</h3><div class="research-grid">')
        title, value, detail = (html.escape(card[key], quote=True)
            for key in ("title", "value", "detail"))
        cell_class = "research-cell research-cell-wide" if card.get("layout") == "wide" else "research-cell"
        cells.append(f'<div class="{cell_class}"><div class="kpi-label">{title}</div>'
            f'<div class="research-value">{value}</div>'
            '<details class="research-evidence"><summary>Evidence details</summary>'
            f'<div class="research-detail">{detail}</div></details></div>')
    streamlit_api.markdown("".join(cells)+'</div>', unsafe_allow_html=True)
