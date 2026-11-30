//! Color wire encoding and per-element color CRDT mutation helpers for the Edgeless
//! floating `Element Toolbar`.

use blocksuite_playground_doc::{DocResult, read::ColorValue, session::PageDocSession};
use y_octo::{AHashMap, Any, SessionValue};

use super::{ElementColorSlot, SpatialItemKind, is_transparent_color, shape_text_color_for_fill};

pub(super) fn color_value_to_any(color: &ColorValue) -> Any {
    match color {
        ColorValue::Single(s) => Any::String(s.clone()),
        ColorValue::Themed { light, dark } => {
            let mut map = AHashMap::default();
            map.insert("dark".into(), Any::String(dark.clone()));
            map.insert("light".into(), Any::String(light.clone()));
            Any::Object(Box::new(map))
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn apply_color_to_element(
    page: &mut PageDocSession,
    id: &str,
    kind: SpatialItemKind,
    surface_id: Option<&str>,
    slot: ElementColorSlot,
    color: &ColorValue,
    legacy_note_token: bool,
    now_ms: u64,
) -> DocResult<()> {
    match (slot, kind) {
        (ElementColorSlot::Fill, SpatialItemKind::Shape) => {
            if let Some(sid) = surface_id {
                let transparent = is_transparent_color(color);
                let text_col = shape_text_color_for_fill(color);
                page.set_surface_element_field(
                    sid,
                    id,
                    "filled",
                    SessionValue::Any(if transparent { Any::False } else { Any::True }),
                    now_ms,
                )?;
                page.set_surface_element_field(
                    sid,
                    id,
                    "fillColor",
                    SessionValue::Any(color_value_to_any(color)),
                    now_ms,
                )?;
                page.set_surface_element_field(
                    sid,
                    id,
                    "color",
                    SessionValue::Any(color_value_to_any(&text_col)),
                    now_ms,
                )?;
            }
        }
        (ElementColorSlot::Fill, SpatialItemKind::Note) => {
            let wire = if legacy_note_token
                && let ColorValue::Single(token) = color
                && let Some(hue) = token.strip_prefix("--affine-palette-shape-")
            {
                Any::String(format!("--affine-v2-edgeless-note-{hue}"))
            } else {
                color_value_to_any(color)
            };
            page.set_block_prop(id, "prop:background", SessionValue::Any(wire), now_ms)?;
        }
        (ElementColorSlot::Fill, SpatialItemKind::Frame) => {
            page.set_block_prop(
                id,
                "prop:background",
                SessionValue::Any(color_value_to_any(color)),
                now_ms,
            )?;
        }
        (ElementColorSlot::Stroke, SpatialItemKind::Shape) => {
            if let Some(sid) = surface_id {
                page.set_surface_element_field(
                    sid,
                    id,
                    "strokeColor",
                    SessionValue::Any(color_value_to_any(color)),
                    now_ms,
                )?;
            }
        }
        (ElementColorSlot::Stroke, SpatialItemKind::Connector) => {
            if let Some(sid) = surface_id {
                page.set_surface_element_field(
                    sid,
                    id,
                    "stroke",
                    SessionValue::Any(color_value_to_any(color)),
                    now_ms,
                )?;
            }
        }
        (
            ElementColorSlot::Stroke,
            SpatialItemKind::SurfaceText | SpatialItemKind::Brush | SpatialItemKind::Highlighter,
        ) => {
            if let Some(sid) = surface_id {
                page.set_surface_element_field(
                    sid,
                    id,
                    "color",
                    SessionValue::Any(color_value_to_any(color)),
                    now_ms,
                )?;
            }
        }
        (ElementColorSlot::Stroke, SpatialItemKind::EdgelessText) => {
            page.set_block_prop(
                id,
                "prop:color",
                SessionValue::Any(color_value_to_any(color)),
                now_ms,
            )?;
        }
        (ElementColorSlot::Text, SpatialItemKind::Shape) => {
            if let Some(sid) = surface_id {
                page.set_surface_element_field(
                    sid,
                    id,
                    "color",
                    SessionValue::Any(color_value_to_any(color)),
                    now_ms,
                )?;
            }
        }
        _ => {}
    }
    Ok(())
}
