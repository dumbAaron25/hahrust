//! The system tray icon (the `SystemTray` part of `HentaiAtHomeClientGUI`).

use std::sync::Arc;

use tray_icon::menu::{Menu, MenuEvent, MenuItem, PredefinedMenuItem};
use tray_icon::{Icon, MouseButtonState, TrayIcon, TrayIconBuilder, TrayIconEvent};

use crate::bridge::{Request, Shared};

/// Keeps the icon in the tray while alive.
pub struct Tray {
    _icon: TrayIcon,
}

pub fn create(shared: &Arc<Shared>, png: &[u8]) -> Option<Tray> {
    let image = eframe::icon_data::from_png_bytes(png).ok()?;
    let icon = Icon::from_rgba(image.rgba, image.width, image.height).ok()?;

    let show = MenuItem::new("Show Hentai@Home", true, None);
    let shutdown = MenuItem::new("Shutdown H@H", true, None);
    let menu = Menu::new();
    menu.append_items(&[&show, &PredefinedMenuItem::separator(), &shutdown])
        .ok()?;

    let s = Arc::clone(shared);
    TrayIconEvent::set_event_handler(Some(move |e: TrayIconEvent| {
        let clicked = matches!(
            e,
            TrayIconEvent::Click {
                button_state: MouseButtonState::Up,
                ..
            } | TrayIconEvent::DoubleClick { .. }
        );
        if clicked {
            s.push(Request::ShowWindow);
        }
    }));

    let s = Arc::clone(shared);
    let (show_id, shutdown_id) = (show.id().clone(), shutdown.id().clone());
    MenuEvent::set_event_handler(Some(Arc::new(move |e: MenuEvent| {
        if e.id == show_id {
            s.push(Request::ShowWindow);
        } else if e.id == shutdown_id {
            s.push(Request::Shutdown);
        }
    })));

    match TrayIconBuilder::new()
        .with_menu(Box::new(menu))
        .with_tooltip("Hentai@Home")
        .with_icon(icon)
        .build()
    {
        Ok(icon) => Some(Tray { _icon: icon }),
        Err(e) => {
            hath::out::warning(&format!("Could not create the tray icon: {e}"));
            None
        }
    }
}
