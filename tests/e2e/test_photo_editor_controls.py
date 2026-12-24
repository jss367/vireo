"""The Photo Editor's template controls reach their handlers.

The template names each control's handler in ``data-editor-on="event:name"``
and a fixed argument in ``data-editor-arg``; ``boot.js`` binds them. These
tests drive the controls with real events and read the working recipe, so a
control bound to the wrong handler, a missing argument, or an argument of the
wrong type (a string where the handler does arithmetic) fails here.
"""

import re

import pytest
from playwright.sync_api import expect

from e2e.module_pages import install_page_module_exposure


@pytest.fixture
def page(browser, page):
    """The Photo Editor's modules as ``pageModules.<file>`` and its state as
    ``editorState`` after every navigation (see module_pages.py). Asks for
    ``browser`` first, as conftest's ``page`` does, so the browser launches
    before ``live_server`` moves HOME."""
    return install_page_module_exposure(page, "photo-editor", "editorState")


PREVIEW_SVG = (
    "<svg xmlns='http://www.w3.org/2000/svg' width='1200' height='800'>"
    "<rect width='1200' height='800' fill='green'/></svg>"
)


def _open_editor(live_server, page):
    errors = []
    page.on("pageerror", lambda error: errors.append(str(error)))
    page.route(
        "**/photos/*/edit-preview?*",
        lambda route: route.fulfill(content_type="image/svg+xml", body=PREVIEW_SVG),
    )
    page.goto(f"{live_server['url']}/edit/{live_server['data']['photos'][0]}")
    page.wait_for_function(
        "() => !editorState.loading && document.getElementById('editorImg').naturalWidth > 0"
    )
    return errors


def _set(page, selector, value, event="input"):
    page.locator(selector).evaluate(
        """(el, [value, event]) => {
            el.value = value;
            el.dispatchEvent(new Event(event, {bubbles: true}));
        }""",
        [str(value), event],
    )


def _recipe(page):
    return page.evaluate("pageModules.recipe.recipeForSave(editorState.recipe)")


def test_every_template_control_names_a_bound_handler(live_server, page):
    """boot.js binds every ``data-editor-on`` control at load, and throws on a
    name its table lacks, which would leave the page without its startup."""
    errors = _open_editor(live_server, page)
    assert errors == []
    controls = page.locator("[data-editor-on]")
    assert controls.count() > 100
    specs = page.evaluate(
        "() => Array.from(document.querySelectorAll('[data-editor-on]'), el => el.dataset.editorOn)"
    )
    assert all(re.fullmatch(r"[a-z]+:\w+( [a-z]+:\w+)*", spec) for spec in specs)
    assert page.evaluate("document.querySelectorAll('[onclick], [oninput], [onchange]').length") == 0


def test_transform_controls_pass_signed_and_named_arguments(live_server, page):
    errors = _open_editor(live_server, page)

    page.get_by_role("button", name="Rotate Left").click()
    assert _recipe(page)["rotation"] == 270
    page.get_by_role("button", name="Rotate Right").click()
    assert "rotation" not in _recipe(page)

    page.get_by_role("button", name="Flip V").click()
    assert _recipe(page)["flip"] == {"vertical": True}
    page.get_by_role("button", name="Flip H").click()
    assert _recipe(page)["flip"] == {"vertical": True, "horizontal": True}

    _set(page, "#straightenRange", "2.5")
    assert _recipe(page)["straighten"] == 2.5
    expect(page.locator("#straightenValue")).to_have_text("2.5")
    assert errors == []


def test_crop_controls_pass_their_ratio_and_field(live_server, page):
    errors = _open_editor(live_server, page)

    page.locator("#aspect43Btn").click()
    assert page.evaluate("editorState.cropAspect") == pytest.approx(1.3333333333)
    expect(page.locator("#aspect43Btn")).to_have_class(re.compile(r"\bactive\b"))
    page.locator("#aspect11Btn").click()
    assert page.evaluate("editorState.cropAspect") == 1
    # A second click on the active ratio unlocks it.
    page.locator("#aspect11Btn").click()
    assert page.evaluate("editorState.cropAspect") is None
    page.get_by_role("button", name="Full Frame").click()
    assert "crop" not in _recipe(page)

    # Focusing a crop field opens crop editing; changing it writes that field.
    page.evaluate("() => { editorState.cropEditing = false; }")
    page.locator("#cropX").focus()
    assert page.evaluate("editorState.cropEditing") is True
    _set(page, "#cropW", "60", event="change")
    _set(page, "#cropH", "50", event="change")
    _set(page, "#cropX", "10", event="change")
    _set(page, "#cropY", "20", event="change")
    assert _recipe(page)["crop"] == pytest.approx({"x": 0.1, "y": 0.2, "w": 0.6, "h": 0.5})
    assert errors == []


def test_zoom_steps_move_in_their_own_direction(live_server, page):
    errors = _open_editor(live_server, page)
    fit = page.evaluate("pageModules.zoom.editorFitZoomPercent()")

    page.locator("#editorZoomIn").click()
    assert page.evaluate("editorState.zoomMode") == "custom"
    zoomed = page.evaluate("editorState.zoomPercent")
    assert zoomed == pytest.approx(fit * 1.25)
    page.locator("#editorZoomIn").click()
    assert page.evaluate("editorState.zoomPercent") == pytest.approx(zoomed * 1.25)
    page.locator("#editorZoomOut").click()
    assert page.evaluate("editorState.zoomPercent") == pytest.approx(zoomed)
    page.locator("#editorZoomOut").click()
    assert page.evaluate("editorState.zoomMode") == "fit"
    assert errors == []


def test_color_controls_write_the_key_their_argument_names(live_server, page):
    errors = _open_editor(live_server, page)

    _set(page, "#curve_shadowsRange", "30")
    _set(page, "#curve_whiteRange", "95")
    adjustments = _recipe(page)["adjustments"]
    assert adjustments["tone_curve"]["shadows"] == 30
    assert adjustments["tone_curve"]["white"] == 95

    color = page.locator("#hslColorSelect").input_value()
    _set(page, "#hslHueRange", "12")
    _set(page, "#hslSaturationRange", "-20")
    _set(page, "#hslLuminanceRange", "8")
    assert _recipe(page)["adjustments"]["hsl"][color] == {"hue": 12, "saturation": -20, "luminance": 8}

    zone = page.locator("#colorGradeZoneSelect").input_value()
    _set(page, "#colorGradeHueRange", "200")
    _set(page, "#colorGradeSaturationRange", "40")
    _set(page, "#colorGradeBalanceRange", "-15")
    grading = _recipe(page)["adjustments"]["color_grading"]
    assert grading[zone] == {"hue": 200, "saturation": 40}
    assert grading["balance"] == -15

    # Input and Output of the selected curve point are separate coordinates.
    page.locator("#curvePointSelect").select_option(index=0)
    page.get_by_role("button", name="Add Point").click()
    selected = int(page.locator("#curvePointSelect").input_value())
    points = page.evaluate("pageModules.color.currentCurvePoints()")
    # A point stays between its neighbors, so move it within that span.
    moved = (points[selected - 1][0] + points[selected][0]) / 2
    _set(page, "#curveInput", moved, event="change")
    _set(page, "#curveOutput", "55", event="change")
    assert page.evaluate("pageModules.color.currentCurvePoints()")[selected] == [moved, 55]
    assert errors == []


def test_export_name_pills_insert_their_own_variable(live_server, page):
    errors = _open_editor(live_server, page)
    page.locator("#exportBtn").click()
    expect(page.locator("#exportOverlay")).to_be_visible()
    template = page.locator("#exportTemplate")
    template.fill("")
    page.locator(".export-var-pill", has_text="{species}").click()
    page.locator(".export-var-pill", has_text="{seq}").click()
    expect(template).to_have_value("{species}{seq}")
    assert errors == []


def test_each_eye_isolates_its_settings_and_keeps_geometry(live_server, page):
    errors = _open_editor(live_server, page)
    groups = {
        'adjustments': {'exposure': 1, 'white_balance': {'tint': 5}, 'texture': -5},
        'tone_curve': {'tone_curve': {'black': 2}, 'point_curves': {'blue': [[0, 10], [100, 100]]}},
        'color_mixer': {'hsl': {'red': {'saturation': 20}, 'orange': {'hue': 10}}},
        'point_color': {'point_color': [{'sample': [120, 50, 50], 'hue': 10}]},
        'color_grading': {'color_grading': {'shadows': {'hue': 220, 'saturation': 15}, 'balance': 8}},
        'optics': {'distortion': 4, 'defringe_green': 10, 'lens_profile': True},
        'detail': {'sharpen': 10, 'sharpen_radius': 2, 'noise_reduction': 5, 'denoise_mode': 'camera'},
    }
    adjustments = {key: value for group in groups.values() for key, value in group.items()}
    page.evaluate("""adjustments => {
        editorState.recipe = {adjustments, rotation: 90};
        pageModules.recipe.syncControls();
        pageModules.crop.markChanged(true);
    }""", adjustments)
    expect(page.locator('.section-eye')).to_have_count(8)
    remaining = adjustments.copy()
    for name, group in groups.items():
        eye = page.locator(f'[data-section="{name}"] .section-eye')
        eye.click()
        expect(eye).to_have_attribute('aria-pressed', 'false')
        for key in group:
            del remaining[key]
        expected = {'rotation': 90}
        if remaining:
            expected['adjustments'] = remaining
        assert page.evaluate('pageModules.recipe.previewRecipe()') == expected
    assert _recipe(page) == {'rotation': 90, 'disabled': {'adjustments': adjustments}}
    for name in groups:
        page.locator(f'[data-section="{name}"] .section-eye').click()
    assert _recipe(page) == {'rotation': 90, 'adjustments': adjustments}
    assert errors == []
