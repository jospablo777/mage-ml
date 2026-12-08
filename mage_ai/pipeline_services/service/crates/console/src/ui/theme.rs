//! Colors and the styles the panels share.

use super::{Block, BorderType, Color, Line, Modifier, Style};

/// The console's colors. Dark is the default; `--light` picks the light palette for
/// terminals with a light background.
#[derive(Clone, Copy)]
pub struct Palette {
    pub(crate) canvas: Color,
    pub(crate) panel: Color,
    pub(crate) border: Color,
    pub(crate) text: Color,
    pub(crate) muted: Color,
    pub(crate) purple: Color,
    pub(crate) lavender: Color,
    pub(crate) rust_accent: Color,
    pub(crate) ice: Color,
    pub(crate) green: Color,
    pub(crate) warning: Color,
    pub(crate) error: Color,
    pub(crate) selected: Color,
}

const fn rgb((r, g, b): mage_brand::Rgb) -> Color {
    Color::Rgb(r, g, b)
}

const fn from_brand(p: mage_brand::Palette) -> Palette {
    Palette {
        canvas: rgb(p.canvas),
        panel: rgb(p.panel),
        border: rgb(p.border),
        text: rgb(p.text),
        muted: rgb(p.muted),
        purple: rgb(p.purple),
        lavender: rgb(p.lavender),
        rust_accent: rgb(p.rust_accent),
        ice: rgb(p.ice),
        green: rgb(p.green),
        warning: rgb(p.warning),
        error: rgb(p.error),
        selected: rgb(p.selected),
    }
}

/// MageML's colors (crates/brand), shared with the mage CLI's dashboards.
pub const DARK: Palette = from_brand(mage_brand::DARK);
pub const LIGHT: Palette = from_brand(mage_brand::LIGHT);

pub(crate) static PALETTE: std::sync::OnceLock<Palette> = std::sync::OnceLock::new();

/// Picks the palette before the first frame; later calls keep the first choice.
pub fn set_palette(palette: Palette) {
    let _ = PALETTE.set(palette);
}

pub(crate) fn palette() -> &'static Palette {
    PALETTE.get_or_init(|| DARK)
}

pub(crate) fn style(color: Color) -> Style {
    Style::default().fg(color)
}

pub(crate) fn strong(color: Color) -> Style {
    style(color).add_modifier(Modifier::BOLD)
}

pub(crate) fn panel(title: impl Into<Line<'static>>) -> Block<'static> {
    Block::bordered()
        .border_type(BorderType::Rounded)
        .border_style(style(palette().border))
        .style(style(palette().text).bg(palette().panel))
        .title_style(strong(palette().muted))
        .title(title)
}
