"""One consistent look for every window of the desktop GUI.

All ttk widgets are drawn by a custom theme derived from "clam", so nothing
falls back to the native Windows look. Classic Tk widgets (Text, Listbox,
Canvas) receive the same palette through the option database. Check marks,
radio dots and the dropdown chevron are drawn per DPI with Pillow.

Call :func:`enable_high_dpi` before the first ``tk.Tk()`` and
:func:`ensure_theme` once per root; everything else reads the cached theme.
"""

from __future__ import annotations

import sys
import time
import tkinter as tk
import tkinter.font as tkfont
from tkinter import ttk

BG = "#f5f6f8"          # window and page background
PANEL = "#ffffff"       # fields, tables, lists, log
TAB_IDLE = "#e9ecf0"    # unselected tabs
HEADING = "#f6f8fa"     # table headings
BORDER = "#d0d7de"
BORDER_STRONG = "#afb8c1"
FG = "#1f2328"
MUTED = "#59636e"
FAINT = "#8c959f"
DISABLED = "#a0a7b0"
ACCENT = "#2f81f7"
ACCENT_HOVER = "#1f6feb"
ACCENT_PRESSED = "#1a5fd0"
ACCENT_SOFT = "#dbe9fe"
ACCENT_DISABLED = "#a9c9fb"
HOVER = "#eef1f4"
PRESSED = "#e2e6ea"
THUMB = "#c4cad2"
THUMB_HOVER = "#a6aeb8"
OK = "#1a7f37"
WARN = "#9a6700"
DANGER = "#cf222e"

_FONT_NAMES = (
    "TkDefaultFont", "TkTextFont", "TkHeadingFont", "TkMenuFont",
    "TkCaptionFont", "TkSmallCaptionFont", "TkIconFont", "TkTooltipFont",
)
_PREFERRED_FAMILIES = ("Microsoft YaHei UI", "Microsoft YaHei", "PingFang SC", "Noto Sans CJK SC")


def enable_high_dpi() -> None:
    """Render sharply on scaled Windows displays instead of being bitmap-stretched.

    Must run before the first Tk window exists. Harmless elsewhere.
    """
    if sys.platform != "win32":
        return
    try:
        import ctypes

        ctypes.windll.shcore.SetProcessDpiAwareness(2)  # per-monitor aware
    except (AttributeError, OSError):
        try:
            import ctypes

            ctypes.windll.user32.SetProcessDPIAware()
        except (AttributeError, OSError):
            pass


def _redraw_window_client(hwnd: int) -> bool:
    """Repaint the Tk client and its children without requesting a background erase."""
    import ctypes
    from ctypes import wintypes

    redraw = ctypes.windll.user32.RedrawWindow
    redraw.argtypes = (wintypes.HWND, ctypes.c_void_p, wintypes.HANDLE, wintypes.UINT)
    redraw.restype = wintypes.BOOL
    # RDW_INVALIDATE | RDW_ALLCHILDREN | RDW_UPDATENOW
    return bool(redraw(hwnd, None, None, 0x0001 | 0x0080 | 0x0100))


def repaint_after_restore(root: tk.Misc) -> None:
    """Refresh the main window once on Windows remaps, not on startup or resize."""
    if sys.platform != "win32":
        return
    mapped_once = False
    pending = False

    def repaint() -> None:
        nonlocal pending
        pending = False
        try:
            if root.winfo_viewable():
                _redraw_window_client(root.winfo_id())
        except (AttributeError, OSError, tk.TclError):
            # The window may have been destroyed, or Win32 unavailable.
            pass

    def on_map(event) -> None:
        nonlocal mapped_once, pending
        # A Toplevel binding also sees its descendants' Map events.
        if event.widget is not root:
            return
        if not mapped_once:
            mapped_once = True
            return
        if not pending:
            pending = True
            root.after_idle(repaint)

    root.bind("<Map>", on_map, add="+")


class Theme:
    """Scale helper, fonts and images shared by every window of one root."""

    def __init__(self, root: tk.Misc) -> None:
        self.root = root
        # Windows reports e.g. 144.07 px/inch at 150 %; keep the scale tidy.
        self.scale = max(1.0, round(root.winfo_fpixels("1i") / 96, 2))
        self.fonts: dict[str, tkfont.Font] = {}
        self.icons: dict[str, object] = {}
        self.control_height = 0

    def px(self, value: float) -> int:
        """Convert a size designed at 100 % scaling into real pixels."""
        if value <= 0:
            return int(value)
        return max(1, round(value * self.scale))

    def pad(self, *values: float) -> tuple[int, ...] | int:
        scaled = tuple(self.px(value) for value in values)
        return scaled[0] if len(scaled) == 1 else scaled


def theme_of(widget: tk.Misc | None) -> Theme | None:
    if widget is None:
        return None
    try:
        root = widget.winfo_toplevel()
        root = getattr(root, "_root", lambda: root)()
    except (AttributeError, tk.TclError):
        return None
    return getattr(root, "_tgdl_theme", None)


def px(widget: tk.Misc | None, value: float) -> int:
    theme = theme_of(widget)
    return theme.px(value) if theme is not None else int(value)


def ensure_theme(root: tk.Misc) -> Theme:
    """Apply the theme once per Tk root, even when called with a child widget."""
    root = root._root()  # ttk elements are shared by the Tk interpreter.
    theme = getattr(root, "_tgdl_theme", None)
    if theme is None:
        theme = Theme(root)
        _apply(root, theme)
        root._tgdl_theme = theme
    return theme


def _family(root: tk.Misc) -> str:
    try:
        available = set(tkfont.families(root))
    except tk.TclError:
        available = set()
    for family in _PREFERRED_FAMILIES:
        if family in available:
            return family
    return tkfont.nametofont("TkDefaultFont", root=root).actual("family")


def _make_icons(root: tk.Misc, theme: Theme) -> dict[str, object]:
    try:
        from PIL import Image, ImageDraw, ImageTk
    except ImportError:  # pragma: no cover - Pillow is a runtime dependency
        return {}

    p = theme.px
    box = p(15)
    ss = 4  # draw 4x larger, then downsample for smooth edges
    stroke = max(ss, round(ss * p(1)))

    def render(width, height, paint):
        big = Image.new("RGBA", (width * ss, height * ss), (0, 0, 0, 0))
        paint(ImageDraw.Draw(big), width * ss, height * ss)
        return ImageTk.PhotoImage(big.resize((width, height), Image.LANCZOS), master=root)

    def square(fill, outline, tick=None):
        def paint(draw, w, h):
            inset = stroke // 2
            draw.rounded_rectangle((inset, inset, w - 1 - inset, h - 1 - inset), radius=w * 0.2,
                                   fill=fill, outline=outline, width=stroke)
            if tick:
                draw.line([(w * 0.25, h * 0.52), (w * 0.43, h * 0.70), (w * 0.76, h * 0.32)],
                          fill=tick, width=round(w * 0.13), joint="curve")
        return render(box, box, paint)

    def circle(fill, outline, dot=None):
        def paint(draw, w, h):
            inset = stroke // 2
            draw.ellipse((inset, inset, w - 1 - inset, h - 1 - inset), fill=fill, outline=outline,
                         width=stroke)
            if dot:
                r = w * 0.2
                draw.ellipse((w / 2 - r, h / 2 - r, w / 2 + r, h / 2 + r), fill=dot)
        return render(box, box, paint)

    def chevron(color):
        def paint(draw, w, h):
            draw.line([(w * 0.30, h * 0.40), (w * 0.50, h * 0.60), (w * 0.70, h * 0.40)],
                      fill=color, width=round(w * 0.09), joint="curve")
        return render(p(16), p(16), paint)

    def sidebar(filled):
        # A window outline with a left panel; the panel is solid while shown.
        def paint(draw, w, h):
            line = round(w * 0.085)
            frame = (w * 0.10, h * 0.18, w * 0.90, h * 0.82)
            divider = w * 0.40
            if filled:
                draw.rounded_rectangle((frame[0], frame[1], divider, frame[3]), radius=w * 0.10,
                                       fill=FG)
            draw.rounded_rectangle(frame, radius=w * 0.10, outline=FG, width=line)
            draw.line([(divider, frame[1]), (divider, frame[3])], fill=FG, width=line)
        return render(p(18), p(18), paint)

    def cross(color):
        def paint(draw, w, h):
            width = round(w * 0.10)
            draw.line([(w * 0.32, h * 0.32), (w * 0.68, h * 0.68)], fill=color, width=width)
            draw.line([(w * 0.68, h * 0.32), (w * 0.32, h * 0.68)], fill=color, width=width)
        return render(p(16), p(16), paint)

    return {
        "box": box,
        "check_off": square(PANEL, BORDER_STRONG),
        "check_off_hover": square(PANEL, ACCENT),
        "check_off_disabled": square(BG, BORDER),
        "check_on": square(ACCENT, ACCENT, "white"),
        "check_on_disabled": square(ACCENT_DISABLED, ACCENT_DISABLED, "white"),
        "radio_off": circle(PANEL, BORDER_STRONG),
        "radio_off_hover": circle(PANEL, ACCENT),
        "radio_off_disabled": circle(BG, BORDER),
        "radio_on": circle(ACCENT, ACCENT, "white"),
        "radio_on_disabled": circle(ACCENT_DISABLED, ACCENT_DISABLED, "white"),
        "chevron": chevron(MUTED),
        "chevron_disabled": chevron(DISABLED),
        "sidebar_on": sidebar(True),
        "sidebar_off": sidebar(False),
        "clear": cross(FAINT),
        "clear_hover": cross(FG),
    }


def _apply(root: tk.Misc, theme: Theme) -> None:
    p = theme.px
    family = _family(root)
    for name in _FONT_NAMES:
        try:
            tkfont.nametofont(name, root=root).configure(
                family=family, size=9, weight="normal", slant="roman")
        except tk.TclError:
            pass
    base = tkfont.nametofont("TkDefaultFont", root=root)
    line = base.metrics("linespace")
    theme.fonts = {
        "base": base,
        "small": tkfont.Font(root, family=family, size=8),
        "bold": tkfont.Font(root, family=family, size=9, weight="bold"),
        "title": tkfont.Font(root, family=family, size=11, weight="bold"),
    }

    style = ttk.Style(root)
    if "tgdl" not in style.theme_names():
        style.theme_create("tgdl", parent="clam")
    style.theme_use("tgdl")

    def flat(name, color, **extra):
        style.configure(name, background=color, lightcolor=color, darkcolor=color, **extra)

    def flat_map(name, pairs, **extra):
        style.map(name, background=pairs, lightcolor=pairs, darkcolor=pairs, **extra)

    style.configure(".", background=BG, foreground=FG, font=base, bordercolor=BORDER,
                    lightcolor=BG, darkcolor=BG, troughcolor=PRESSED, fieldbackground=PANEL,
                    selectbackground=ACCENT_SOFT, selectforeground=FG, insertcolor=FG,
                    focuscolor=ACCENT, arrowcolor=MUTED, relief="flat")
    style.map(".", foreground=[("disabled", DISABLED)])

    # Buttons: relief="raised" makes clam draw its 1px outer border, while the
    # light/dark bevel colours equal the fill so the button still looks flat.
    button_pad = (p(12), p(4))
    flat("TButton", PANEL, bordercolor=BORDER, anchor="center", padding=button_pad, relief="raised")
    flat_map("TButton", [("disabled", BG), ("pressed", PRESSED), ("active", HOVER)],
             bordercolor=[("disabled", BORDER), ("focus", ACCENT), ("active", BORDER_STRONG)])
    flat("Accent.TButton", ACCENT, foreground="white", bordercolor=ACCENT)
    accent_states = [("disabled", ACCENT_DISABLED), ("pressed", ACCENT_PRESSED),
                     ("active", ACCENT_HOVER)]
    flat_map("Accent.TButton", accent_states, bordercolor=accent_states,
             foreground=[("disabled", "white")])

    # Text fields.
    field_pad = (p(6), p(4))
    field_focus = [("focus", ACCENT)]
    for name in ("TEntry", "TCombobox", "TSpinbox"):
        style.configure(name, fieldbackground=PANEL, bordercolor=BORDER, lightcolor=PANEL,
                        darkcolor=PANEL, padding=field_pad, insertcolor=FG,
                        arrowsize=p(12), arrowcolor=MUTED, background=PANEL)
        style.map(name, bordercolor=field_focus + [("hover", BORDER_STRONG)],
                  lightcolor=field_focus, darkcolor=field_focus,
                  fieldbackground=[("disabled", BG), ("readonly", PANEL)],
                  foreground=[("disabled", DISABLED)],
                  arrowcolor=[("disabled", DISABLED)],
                  background=[("active", HOVER), ("pressed", PRESSED)])
    style.map("TEntry", fieldbackground=[("disabled", BG), ("readonly", BG)])
    style.map("TCombobox", fieldbackground=[("disabled", BG), ("readonly", PANEL)],
              selectbackground=[("readonly", PANEL)], selectforeground=[("readonly", FG)])

    # Check, radio and dropdown arrow: image elements drawn per DPI. clam
    # draws a cross for "checked" and a boxed black triangle for the arrow.
    icons = theme.icons = _make_icons(root, theme)
    if icons:
        indicator_width = icons["box"] + p(7)
        style.element_create(
            "tgdl.Check.indicator", "image", icons["check_off"],
            ("disabled", "selected", icons["check_on_disabled"]),
            ("disabled", icons["check_off_disabled"]),
            ("selected", icons["check_on"]), ("active", icons["check_off_hover"]),
            width=indicator_width, sticky="w",
        )
        style.element_create(
            "tgdl.Radio.indicator", "image", icons["radio_off"],
            ("disabled", "selected", icons["radio_on_disabled"]),
            ("disabled", icons["radio_off_disabled"]),
            ("selected", icons["radio_on"]), ("active", icons["radio_off_hover"]),
            width=indicator_width, sticky="w",
        )
        for name, kind, indicator in (("TCheckbutton", "Checkbutton", "tgdl.Check.indicator"),
                                      ("TRadiobutton", "Radiobutton", "tgdl.Radio.indicator")):
            style.layout(name, [(f"{kind}.padding", {"sticky": "nswe", "children": [
                (indicator, {"side": "left", "sticky": ""}),
                (f"{kind}.focus", {"side": "left", "sticky": "w", "children": [
                    (f"{kind}.label", {"sticky": "nswe"})]})]})])
        style.element_create(
            "tgdl.Combobox.downarrow", "image", icons["chevron"],
            ("disabled", icons["chevron_disabled"]), width=p(26), sticky="",
        )
        # clam's Combobox.field leaves its right edge to the arrow button that
        # is replaced here, so use the entry field, which draws all four sides.
        style.layout("TCombobox", [("Entry.field", {"sticky": "nswe", "children": [
            ("tgdl.Combobox.downarrow", {"side": "right", "sticky": "ns"}),
            ("Combobox.padding", {"expand": "1", "sticky": "nswe", "children": [
                ("Combobox.textarea", {"sticky": "nswe"})]})]})])
    for name in ("TCheckbutton", "TRadiobutton"):
        style.configure(name, background=BG, padding=(0, p(2)))
        style.map(name, background=[("active", BG)])

    # Notebook tabs.
    style.configure("TNotebook", background=BG, bordercolor=BORDER, lightcolor=BG, darkcolor=BG,
                    tabmargins=(0, 0, 0, 0))
    flat("TNotebook.Tab", TAB_IDLE, foreground=MUTED, bordercolor=BORDER,
         padding=(p(14), p(5)))
    flat_map("TNotebook.Tab", [("selected", BG), ("active", HOVER)],
             foreground=[("selected", FG)], expand=[("selected", (0, 0, 0, 0))])

    # Tables.
    flat("Treeview", PANEL, fieldbackground=PANEL, foreground=FG, bordercolor=BORDER,
         rowheight=int(line * 1.75))
    style.map("Treeview", background=[("selected", ACCENT_SOFT)],
              foreground=[("selected", FG), ("disabled", DISABLED)])
    flat("Treeview.Heading", HEADING, foreground=MUTED, bordercolor=BORDER, relief="flat",
         padding=(p(8), p(4)))
    flat_map("Treeview.Heading", [("active", HOVER)])

    # Scrollbars: thumb only, no arrow buttons.
    for orient, sticky in (("Vertical", "ns"), ("Horizontal", "ew")):
        name = f"{orient}.TScrollbar"
        style.layout(name, [(f"{orient}.Scrollbar.trough", {"sticky": sticky, "children": [
            (f"{orient}.Scrollbar.thumb", {"expand": "1", "sticky": "nswe"})]})])
        flat(name, THUMB, troughcolor=BG, bordercolor=BG, arrowsize=p(10), gripcount=0)
        flat_map(name, [("pressed", THUMB_HOVER), ("active", THUMB_HOVER)])

    # Progress, separators, panes, frames.
    flat("Horizontal.TProgressbar", ACCENT, troughcolor=PRESSED, bordercolor=PRESSED,
         thickness=p(8))
    style.configure("TSeparator", background=BORDER)
    style.configure("Sash", sashthickness=p(6), gripcount=0, background=BG,
                    lightcolor=BG, bordercolor=BG)
    style.configure("TLabelframe", background=BG, bordercolor=BORDER, lightcolor=BG,
                    darkcolor=BG, relief="raised")
    style.configure("TLabelframe.Label", foreground=MUTED)
    style.configure("Card.TFrame", background=PANEL)
    style.configure("Cell.TFrame", background=PANEL, bordercolor=BORDER, lightcolor=PANEL,
                    darkcolor=PANEL, relief="solid", borderwidth=1)
    style.configure("Card.TLabel", background=PANEL)
    style.configure("Card.TCheckbutton", background=PANEL)
    style.map("Card.TCheckbutton", background=[("active", PANEL)])

    # Text roles.
    style.configure("Muted.TLabel", foreground=MUTED)
    style.configure("Faint.TLabel", foreground=FAINT, font=theme.fonts["small"])
    style.configure("Link.TLabel", foreground=ACCENT)
    style.map("Link.TLabel", foreground=[("disabled", DISABLED), ("active", ACCENT_HOVER)])
    style.configure("Ok.TLabel", foreground=OK)
    style.configure("Warn.TLabel", foreground=WARN)
    style.configure("Danger.TLabel", foreground=DANGER)
    style.configure("Section.TLabel", font=theme.fonts["title"])
    style.configure("Placeholder.TLabel", foreground=FAINT, background=PANEL)
    style.configure("Clear.TLabel", background=PANEL)

    # Classic Tk widgets.
    try:
        root.configure(background=BG)
    except tk.TclError:
        pass
    for pattern, value in (
        ("*Toplevel.background", BG),
        ("*Text.background", PANEL), ("*Text.foreground", FG), ("*Text.relief", "flat"),
        ("*Text.borderWidth", 0), ("*Text.highlightThickness", 1),
        ("*Text.highlightBackground", BORDER), ("*Text.highlightColor", ACCENT),
        ("*Text.selectBackground", ACCENT_SOFT), ("*Text.selectForeground", FG),
        ("*Text.inactiveSelectBackground", ACCENT_SOFT),
        ("*Text.insertBackground", FG), ("*Text.font", base),
        ("*Listbox.background", PANEL), ("*Listbox.foreground", FG), ("*Listbox.relief", "flat"),
        ("*Listbox.selectBackground", ACCENT_SOFT), ("*Listbox.selectForeground", FG),
        ("*Listbox.font", base), ("*Listbox.highlightThickness", 0),
        ("*TCombobox*Listbox.background", PANEL), ("*TCombobox*Listbox.foreground", FG),
        ("*TCombobox*Listbox.selectBackground", ACCENT_SOFT),
        ("*TCombobox*Listbox.selectForeground", FG), ("*TCombobox*Listbox.font", base),
        ("*Canvas.background", BG), ("*Canvas.highlightThickness", 0),
        ("*Menu.background", PANEL), ("*Menu.foreground", FG),
        ("*Menu.activeBackground", ACCENT_SOFT), ("*Menu.activeForeground", FG),
        ("*Menu.font", base),
    ):
        root.option_add(pattern, value)

    # One control height for everything that sits on a row together.
    probes = {
        "TButton": ttk.Button(root, text="按钮"),
        "Accent.TButton": ttk.Button(root, text="按钮", style="Accent.TButton"),
        "TEntry": ttk.Entry(root),
        "TCombobox": ttk.Combobox(root),
    }
    root.update_idletasks()
    target = max(widget.winfo_reqheight() for widget in probes.values())
    for name, widget in probes.items():
        diff = target - widget.winfo_reqheight()
        if diff:
            left, top = button_pad if "Button" in name else field_pad
            padding = (left, top + diff // 2, left, top + diff - diff // 2)
            style.configure(name, padding=padding)
            if name == "TEntry":  # spinboxes share the entry metrics
                style.configure("TSpinbox", padding=padding)
    for widget in probes.values():
        widget.destroy()
    theme.control_height = target

    # Square icon buttons with the same height as the text controls.
    style.configure("Icon.TButton", padding=0, width=0)
    if icons:
        probe = ttk.Button(root, image=icons["sidebar_on"], style="Icon.TButton")
        root.update_idletasks()
        pad_x = max(0, target - probe.winfo_reqwidth())
        pad_y = max(0, target - probe.winfo_reqheight())
        style.configure("Icon.TButton", padding=(pad_x // 2, pad_y // 2,
                                                 pad_x - pad_x // 2, pad_y - pad_y // 2))
        probe.destroy()


# ---------------------------------------------------------------------------
# Widgets and helpers
# ---------------------------------------------------------------------------
def primary_button(parent: tk.Misc, text: str, **options) -> ttk.Button:
    """The one emphasised action of an area."""
    options.setdefault("cursor", "hand2")
    return ttk.Button(parent, text=text, style="Accent.TButton", **options)


def link_label(parent: tk.Misc, text: str, command, **options) -> ttk.Label:
    """A clickable text action for low-emphasis commands in dense rows."""
    label = ttk.Label(parent, text=text, style="Link.TLabel", cursor="hand2", takefocus=True,
                      **options)

    def invoke(_event=None):
        if "disabled" not in label.state():
            command()

    label.bind("<Button-1>", invoke)
    label.bind("<Return>", invoke)
    label.bind("<space>", invoke)
    label.bind("<Enter>", lambda _event: label.state(("active",)))
    label.bind("<Leave>", lambda _event: label.state(("!active",)))
    return label


def auto_hide(bar: ttk.Scrollbar, show, hide=None):
    """Return a scroll callback that shows ``bar`` only while content overflows."""
    hide = hide or bar.pack_forget
    state = {"shown_at": 0.0, "recheck": None}

    def recheck():
        state["recheck"] = None
        try:
            command = bar.cget("command")
            if command:
                update(*bar.tk.splitlist(bar.tk.call(command)))
        except tk.TclError:
            pass

    def update(first, last):
        bar.set(first, last)
        if float(first) <= 0.0 and float(last) >= 1.0:
            if not bar.winfo_manager():
                return
            # Wrapped text can fit only because the bar went away; hiding it
            # straight after showing it would flicker at that width, so look
            # again once the layout has settled.
            if time.monotonic() - state["shown_at"] > 0.5:
                hide()
            elif state["recheck"] is None:
                state["recheck"] = bar.after(700, recheck)
        elif not bar.winfo_manager():
            # Layout passes before the window is on screen cannot flicker.
            state["shown_at"] = time.monotonic() if bar.winfo_toplevel().winfo_ismapped() else 0.0
            show()

    return update


def scrolled(parent: tk.Misc, factory, *, horizontal: bool = False):
    """Build ``factory(frame)`` inside a frame with auto-hiding scrollbars.

    Returns ``(frame, widget)``; place the frame, not the widget.
    """
    frame = ttk.Frame(parent)
    widget = factory(frame)
    frame.rowconfigure(0, weight=1)
    frame.columnconfigure(0, weight=1)
    widget.grid(row=0, column=0, sticky="nsew")
    gap = px(parent, 2)
    vertical = ttk.Scrollbar(frame, orient="vertical", command=widget.yview)
    widget.configure(yscrollcommand=auto_hide(
        vertical, lambda: vertical.grid(row=0, column=1, sticky="ns", padx=(gap, 0)),
        vertical.grid_remove))
    if horizontal:
        bar = ttk.Scrollbar(frame, orient="horizontal", command=widget.xview)
        widget.configure(xscrollcommand=auto_hide(
            bar, lambda: bar.grid(row=1, column=0, sticky="ew", pady=(gap, 0)), bar.grid_remove))
        frame.horizontal_scrollbar = bar
    frame.vertical_scrollbar = vertical
    return frame, widget


class ScrolledText(tk.Text):
    """Drop-in for ``tkinter.scrolledtext.ScrolledText`` with a themed, auto-hiding bar."""

    def __init__(self, master=None, **options):
        self.frame = ttk.Frame(master)
        options.setdefault("padx", px(master, 8))
        options.setdefault("pady", px(master, 6))
        super().__init__(self.frame, **options)
        self.frame.rowconfigure(0, weight=1)
        self.frame.columnconfigure(0, weight=1)
        tk.Text.grid(self, row=0, column=0, sticky="nsew")
        self.vbar = ttk.Scrollbar(self.frame, orient="vertical", command=self.yview)
        gap = px(master, 2)
        self.configure(yscrollcommand=auto_hide(
            self.vbar, lambda: self.vbar.grid(row=0, column=1, sticky="ns", padx=(gap, 0)),
            self.vbar.grid_remove))
        # Geometry calls address the frame, exactly like the stdlib widget.
        methods = (vars(tk.Pack).keys() | vars(tk.Grid).keys() | vars(tk.Place).keys()) \
            - vars(tk.Text).keys()
        for name in methods:
            if not name.startswith("_") and name not in ("config", "configure"):
                setattr(self, name, getattr(self.frame, name))

    def __str__(self):
        return str(self.frame)


class Placeholder:
    """Grey hint drawn inside an entry while it is empty and unfocused.

    Unlike inserting hint text, the entry's variable stays empty, so traces
    and validation never see the hint.
    """

    def __init__(self, entry: ttk.Entry, text: str, variable: tk.Variable | None = None,
                 clear_button: bool = False) -> None:
        self.entry = entry
        self.variable = variable
        self.label = ttk.Label(entry, text=text, style="Placeholder.TLabel", cursor="xterm")
        self.label.bind("<Button-1>", lambda _event: entry.focus_set())
        self.clear = None
        theme = theme_of(entry)
        if clear_button and theme is not None and theme.icons:
            self.clear = ttk.Label(entry, image=theme.icons["clear"], style="Clear.TLabel",
                                   cursor="hand2")
            self.clear.bind("<Button-1>", self._clear)
            self.clear.bind("<Enter>",
                            lambda _e: self.clear.configure(image=theme.icons["clear_hover"]))
            self.clear.bind("<Leave>",
                            lambda _e: self.clear.configure(image=theme.icons["clear"]))
        entry.bind("<FocusIn>", self.refresh, add="+")
        entry.bind("<FocusOut>", self.refresh, add="+")
        entry.bind("<KeyRelease>", self.refresh, add="+")
        entry.bind("<Escape>", self._clear, add="+")
        if variable is not None:
            variable.trace_add("write", lambda *_: self.refresh())
        entry.after_idle(self.refresh)

    def _value(self) -> str:
        try:
            return self.variable.get() if self.variable is not None else self.entry.get()
        except tk.TclError:
            return ""

    def _clear(self, _event=None):
        if self.variable is not None:
            self.variable.set("")
        else:
            self.entry.delete(0, "end")
        self.refresh()

    def refresh(self, _event=None) -> None:
        if not self.entry.winfo_exists():
            return
        empty = not self._value()
        inset = px(self.entry, 7)
        try:
            focused = self.entry.focus_get() is self.entry
        except (KeyError, tk.TclError):
            focused = False
        if empty and not focused:
            self.label.place(x=inset, rely=0.5, anchor="w")
        else:
            self.label.place_forget()
        if self.clear is not None:
            if empty:
                self.clear.place_forget()
            else:
                self.clear.place(relx=1.0, x=-px(self.entry, 4), rely=0.5, anchor="e")


def dialog_frame(win: tk.Toplevel, **options) -> ttk.Frame:
    """Themed body for a dialog window (Toplevel itself is a classic widget)."""
    options.setdefault("padding", (px(win, 18), px(win, 14)))
    frame = ttk.Frame(win, **options)
    frame.pack(fill="both", expand=True)
    return frame


def ask_string(parent: tk.Misc, title: str, prompt: str, *, initialvalue: str = "",
               show: str = "") -> str | None:
    """Themed replacement for ``simpledialog.askstring``.

    Blocks like the stdlib dialog and returns ``None`` when cancelled.
    """
    owner = parent.winfo_toplevel()
    win = tk.Toplevel(owner)
    win.withdraw()
    win.title(title)
    win.transient(owner)
    win.resizable(False, False)
    body = dialog_frame(win)
    ttk.Label(body, text=prompt, wraplength=px(win, 360)).pack(anchor="w")
    value = tk.StringVar(win, value=initialvalue or "")
    entry = ttk.Entry(body, textvariable=value, width=36, show=show)
    entry.pack(fill="x", pady=(px(win, 6), px(win, 14)))
    buttons = ttk.Frame(body)
    buttons.pack(anchor="e")
    result: list[str | None] = [None]

    def accept(_event=None):
        result[0] = value.get()
        win.destroy()

    def cancel(_event=None):
        win.destroy()

    ttk.Button(buttons, text="取消", command=cancel).pack(side="right")
    primary_button(buttons, "确定", command=accept).pack(side="right", padx=(0, px(win, 8)))
    win.bind("<Return>", accept)
    win.bind("<Escape>", cancel)
    win.protocol("WM_DELETE_WINDOW", cancel)
    center_over(win, owner)
    win.deiconify()
    entry.focus_set()
    entry.select_range(0, "end")
    grab_when_visible(win)
    owner.wait_window(win)
    return result[0]


def grab_when_visible(win: tk.Toplevel, attempts: int = 20) -> None:
    """Make a dialog modal once it is mapped, without blocking if it never is."""
    def attempt(left):
        if not win.winfo_exists():
            return
        try:
            win.grab_set()
        except tk.TclError:
            if left > 0:
                win.after(50, attempt, left - 1)

    win.after_idle(attempt, attempts)


class ThemedDialogs:
    """Stands in for the ``tkinter.simpledialog`` module (only ``askstring``)."""

    def __init__(self, root: tk.Misc) -> None:
        self._root = root

    def askstring(self, title, prompt, *, parent=None, initialvalue=None, show=None, **_ignored):
        return ask_string(parent or self._root, title, prompt,
                          initialvalue=initialvalue or "", show=show or "")


def centered_position(owner: tk.Misc, width: int, height: int) -> tuple[int, int]:
    """Top-left corner placing a width x height window over the middle of owner, on screen."""
    x = owner.winfo_rootx() + (owner.winfo_width() - width) // 2
    y = owner.winfo_rooty() + (owner.winfo_height() - height) // 3
    x = max(0, min(x, owner.winfo_screenwidth() - width))
    y = max(0, min(y, owner.winfo_screenheight() - height))
    return x, y


def center_over(win: tk.Toplevel, owner: tk.Misc) -> None:
    """Place a dialog over the middle of its owner, kept on screen."""
    try:
        win.update_idletasks()
        x, y = centered_position(owner, win.winfo_reqwidth(), win.winfo_reqheight())
        win.geometry(f"+{x}+{y}")
    except tk.TclError:
        pass


_PROGRESS_COLORS = {"active": ACCENT, "done": OK, "idle": FAINT}


def progress_image(theme: Theme | None, ratio: float, kind: str = "active"):
    """A small rounded progress bar for table rows (cached per 2 % step)."""
    if theme is None:
        return None
    step = max(0, min(50, round(ratio * 50)))
    key = f"progress:{kind}:{step}"
    image = theme.icons.get(key)
    if image is not None:
        return image
    try:
        from PIL import Image, ImageDraw, ImageTk
    except ImportError:  # pragma: no cover - Pillow is a runtime dependency
        return None
    p = theme.px
    width, bar_width, height, bar_height = p(84), p(70), p(14), p(6)
    ss = 4
    big = Image.new("RGBA", (width * ss, height * ss), (0, 0, 0, 0))
    draw = ImageDraw.Draw(big)
    top = (height - bar_height) * ss // 2
    box = (0, top, bar_width * ss, top + bar_height * ss)
    radius = bar_height * ss // 2
    draw.rounded_rectangle(box, radius=radius, fill=PRESSED)
    filled = round(bar_width * ss * step / 50)
    if filled:
        draw.rounded_rectangle((0, top, max(filled, 2 * radius), top + bar_height * ss),
                               radius=radius, fill=_PROGRESS_COLORS.get(kind, ACCENT))
    image = ImageTk.PhotoImage(big.resize((width, height), Image.LANCZOS), master=theme.root)
    theme.icons[key] = image
    return image


def elide_middle(text: str, font: tkfont.Font, width: int) -> str:
    """Shorten ``text`` with a middle ellipsis so it fits ``width`` pixels."""
    if width <= 0 or font.measure(text) <= width:
        return text
    keep_tail = len(text) // 2
    keep_head = len(text) - keep_tail
    while keep_head + keep_tail > 2:
        candidate = text[:keep_head] + "…" + text[len(text) - keep_tail:]
        if font.measure(candidate) <= width:
            return candidate
        if keep_head >= keep_tail:
            keep_head -= 1
        else:
            keep_tail -= 1
    return "…"
