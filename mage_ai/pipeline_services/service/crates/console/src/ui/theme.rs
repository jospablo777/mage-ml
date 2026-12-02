//! Colors and the styles the panels share.

use super::*;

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

pub const DARK: Palette = Palette {
    canvas: Color::Rgb(24, 24, 28),
    panel: Color::Rgb(35, 36, 41),
    border: Color::Rgb(68, 68, 79),
    text: Color::Rgb(249, 250, 252),
    muted: Color::Rgb(180, 184, 192),
    purple: Color::Rgb(149, 111, 255),
    lavender: Color::Rgb(196, 185, 239),
    rust_accent: Color::Rgb(232, 139, 97),
    ice: Color::Rgb(149, 236, 226),
    green: Color::Rgb(47, 203, 82),
    warning: Color::Rgb(255, 204, 25),
    error: Color::Rgb(255, 84, 125),
    selected: Color::Rgb(53, 43, 78),
};

pub const LIGHT: Palette = Palette {
    canvas: Color::Rgb(250, 251, 252),
    panel: Color::Rgb(255, 255, 255),
    border: Color::Rgb(201, 205, 212),
    text: Color::Rgb(22, 24, 29),
    muted: Color::Rgb(91, 98, 112),
    purple: Color::Rgb(107, 80, 215),
    lavender: Color::Rgb(78, 50, 188),
    rust_accent: Color::Rgb(183, 80, 32),
    ice: Color::Rgb(0, 128, 140),
    green: Color::Rgb(0, 138, 21),
    warning: Color::Rgb(160, 110, 0),
    error: Color::Rgb(204, 0, 54),
    selected: Color::Rgb(232, 226, 252),
};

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
