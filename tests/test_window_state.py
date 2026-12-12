"""Window geometry survives restarts but never restores off-screen coordinates."""

from tgdl import window_state


def test_save_and_restore_normal_window(tmp_path, monkeypatch):
    target = tmp_path / "window_state.json"
    monkeypatch.setattr(window_state, "window_state_path", lambda: target)
    assert window_state.load_window_geometry(1920, 1080) == "1080x820"
    assert window_state.save_window_geometry("1180x760+220+110", 1920, 1080)
    assert window_state.load_window_geometry(1920, 1080) == "1180x760+220+110"
    assert target.exists()


def test_restore_clamps_and_rejects_unavailable_screen_placement(tmp_path, monkeypatch):
    target = tmp_path / "window_state.json"
    monkeypatch.setattr(window_state, "window_state_path", lambda: target)
    assert window_state.save_window_geometry("1000x700+800+200", 1920, 1080)
    assert window_state.load_window_geometry(1280, 800) == "1000x700+280+100"
    assert window_state.load_window_geometry(800, 600) == "800x600"
    target.write_text('{"geometry":"9999x9999+5000+5000"}', encoding="utf-8")
    assert window_state.load_window_geometry(1920, 1080) == "1080x820"


def test_rejects_invalid_or_corrupt_state(tmp_path, monkeypatch):
    target = tmp_path / "window_state.json"
    monkeypatch.setattr(window_state, "window_state_path", lambda: target)
    for value in ("100x100+20+20", "1080x820-300-100", "zoomed", "foo"):
        assert not window_state.save_window_geometry(value, 1920, 1080)
    target.write_text("not-json", encoding="utf-8")
    assert window_state.load_window_geometry(1920, 1080) == "1080x820"

def test_small_display_caps_first_window_and_can_restore_it(tmp_path, monkeypatch):
    target = tmp_path / "window_state.json"
    monkeypatch.setattr(window_state, "window_state_path", lambda: target)
    assert window_state.load_window_geometry(1024, 768) == "1024x768"
    assert window_state.load_window_geometry(720, 576) == "720x576"
    assert window_state.save_window_geometry("720x576+0+0", 720, 576)
    assert window_state.load_window_geometry(720, 576) == "720x576+0+0"
    assert window_state.load_window_geometry(1920, 1080) == "1080x820"


def test_geometry_saved_before_high_dpi_is_converted_not_shrunk(tmp_path, monkeypatch):
    target = tmp_path / "window_state.json"
    monkeypatch.setattr(window_state, "window_state_path", lambda: target)
    assert window_state.load_window_geometry(2560, 1440, 1.5) == "1620x1230"
    # Files written by older versions have no scale: they were measured at 100 %.
    target.write_text('{"geometry":"1000x700+100+50"}', encoding="utf-8")
    assert window_state.load_window_geometry(2560, 1440, 1.5) == "1500x1050+150+75"
    assert window_state.minimum_size(2560, 1440, 1.5) == (1185, 930)


def test_scale_and_sidebar_layout_round_trip(tmp_path, monkeypatch):
    target = tmp_path / "window_state.json"
    monkeypatch.setattr(window_state, "window_state_path", lambda: target)
    assert window_state.load_sidebar_state() == (True, None)
    assert window_state.save_window_geometry("1620x1230+30+40", 2560, 1440, scale=1.5,
                                             sidebar=(False, 300))
    assert window_state.load_window_geometry(2560, 1440, 1.5) == "1620x1230+30+40"
    # Moving to a 100 % display converts the saved physical pixels back.
    assert window_state.load_window_geometry(1920, 1080, 1.0) == "1080x820+20+27"
    assert window_state.load_sidebar_state() == (False, 300)


def test_restored_window_must_reach_the_scaled_minimum(tmp_path, monkeypatch):
    target = tmp_path / "window_state.json"
    monkeypatch.setattr(window_state, "window_state_path", lambda: target)
    target.write_text('{"geometry":"1000x800+0+0","scale":1.5,'
                      '"sidebar":{"visible":"no","width":5}}', encoding="utf-8")
    assert window_state.load_window_geometry(2560, 1440, 1.5) == "1620x1230"
    assert window_state.load_sidebar_state() == (True, None)
