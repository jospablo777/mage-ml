//! MageML's mark and colors for terminal interfaces: the pipeline console of exported
//! services (crates/console) and the `mage` CLI's dashboards (`rust/mageml_cli`). No
//! dependencies: each interface maps [`Rgb`] to its own color type.

/// A color as red, green and blue.
pub type Rgb = (u8, u8, u8);

/// The interface's colors, as the editor's dark and light themes use them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Palette {
    pub canvas: Rgb,
    pub panel: Rgb,
    pub border: Rgb,
    pub text: Rgb,
    pub muted: Rgb,
    pub purple: Rgb,
    pub lavender: Rgb,
    pub rust_accent: Rgb,
    pub ice: Rgb,
    pub green: Rgb,
    pub warning: Rgb,
    pub error: Rgb,
    pub selected: Rgb,
}

/// The default: dark terminals.
pub const DARK: Palette = Palette {
    canvas: (24, 24, 28),
    panel: (35, 36, 41),
    border: (68, 68, 79),
    text: (249, 250, 252),
    muted: (180, 184, 192),
    purple: (149, 111, 255),
    lavender: (196, 185, 239),
    rust_accent: (232, 139, 97),
    ice: (149, 236, 226),
    green: (47, 203, 82),
    warning: (255, 204, 25),
    error: (255, 84, 125),
    selected: (53, 43, 78),
};

/// For terminals with a light background.
pub const LIGHT: Palette = Palette {
    canvas: (250, 251, 252),
    panel: (255, 255, 255),
    border: (201, 205, 212),
    text: (22, 24, 29),
    muted: (91, 98, 112),
    purple: (107, 80, 215),
    lavender: (78, 50, 188),
    rust_accent: (183, 80, 32),
    ice: (0, 128, 140),
    green: (0, 138, 21),
    warning: (160, 110, 0),
    error: (204, 0, 54),
    selected: (232, 226, 252),
};

/// The mark (the editor's GradientLogo.tsx), drawn with half-block cells.
pub mod logo {
    use super::Rgb;

    /// Polygons on a 20 x 14 grid: the back stroke (drawn faint), the front stroke and the
    /// right bar.
    const SHAPES: [&[(f64, f64)]; 3] = [
        &[
            (15.3266, 0.0),
            (19.2641, 0.0),
            (11.9687, 14.0),
            (8.03125, 14.0),
        ],
        &[
            (11.9692, 0.0),
            (8.03164, 0.0),
            (0.736_328, 14.0),
            (4.67383, 14.0),
            (8.03164, 7.55626),
            (8.03164, 14.0),
            (11.9691, 14.0),
        ],
        &[
            (15.3269, 0.0),
            (19.2644, 0.0),
            (19.2644, 14.0),
            (15.3269, 14.0),
        ],
    ];

    /// Whether a point is inside a polygon (even-odd rule).
    pub fn inside((x, y): (f64, f64), polygon: &[(f64, f64)]) -> bool {
        let edges = polygon
            .iter()
            .zip(polygon.iter().cycle().skip(polygon.len() - 1));
        edges
            .filter(|&(&(xi, yi), &(xj, yj))| {
                (yi > y) != (yj > y) && x < (xj - xi) * (y - yi) / (yj - yi) + xi
            })
            .count()
            % 2
            == 1
    }

    /// The color of the pixel at (x, y) of a `width` x `height` pixel area (two pixels per
    /// cell row), the gradient from purple to blue blended over `canvas`; None outside the
    /// mark.
    pub fn pixel(x: u16, y: u16, width: u16, height: u16, canvas: Rgb) -> Option<Rgb> {
        let point = (
            (f64::from(x) + 0.5) * 20.0 / f64::from(width.max(1)),
            (f64::from(y) + 0.5) * 14.0 / f64::from(height.max(1)),
        );
        let layer = SHAPES.iter().rposition(|polygon| inside(point, polygon))?;
        let t = f64::from(x) / f64::from(width.max(1));
        let opacity = if layer == 0 { 0.4 } else { 1.0 };
        #[allow(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "a blend of two channels, 0 to 255"
        )]
        let blend = |from: f64, to: f64, base: u8| {
            let base = f64::from(base);
            (base + ((from + (to - from) * t) - base) * opacity) as u8
        };
        Some((
            blend(125.0, 42.0, canvas.0),
            blend(85.0, 178.0, canvas.1),
            blend(236.0, 254.0, canvas.2),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::logo::{inside, pixel};
    use super::*;

    #[test]
    fn points_inside_and_outside() {
        let square = [(0.0, 0.0), (2.0, 0.0), (2.0, 2.0), (0.0, 2.0)];
        assert!(inside((1.0, 1.0), &square));
        assert!(!inside((3.0, 1.0), &square));
    }

    #[test]
    fn the_mark_has_its_bar_and_gaps() {
        // The right bar is solid; the gap between the strokes and the bar is not.
        assert!(pixel(11, 1, 12, 8, DARK.canvas).is_some());
        assert!(pixel(8, 7, 12, 8, DARK.canvas).is_none());
        assert_ne!(DARK, LIGHT);
    }
}
