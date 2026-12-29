"""Time warm 1:1 comparisons through the real Library keyboard and detail paths."""

import json
import math
import statistics

from PIL import Image
from playwright.sync_api import expect

SWITCHES = 30
MEDIAN_BUDGET_MS = 100
P95_BUDGET_MS = 200
SIZE = (6000, 4000)


def _warm_pair(live_server, page, tmp_path):
    second, first = live_server["data"]["photos"][-2:]
    reads = []

    def original(route):
        pid = int(route.request.url.split("/")[-2])
        reads.append(pid)
        route.fulfill(path=tmp_path / f"{pid}.jpg")

    for pid, color in [(first, "teal"), (second, "orange")]:
        with Image.new("RGB", SIZE, color) as pixels:
            pixels.save(tmp_path / f"{pid}.jpg")
    preview = tmp_path / "preview.jpg"
    Image.new("RGB", (1200, 800), "teal").save(preview)
    page.route("**/api/library/media/*/*/preview?*", lambda route: route.fulfill(path=preview))
    page.route("**/api/library/media/*/*/original?*", original)
    page.set_viewport_size({"width": 1040, "height": 780})
    page.goto(live_server["url"] + "/library")
    # Listen before the viewer registers its capturing keyboard handler.
    run = page.evaluate_handle(_MONITOR, {"first": first, "second": second, "width": SIZE[0]})
    page.locator(".lv-card img").first.dblclick()
    image = page.locator("#dialogBody .lv-stage img")
    page.get_by_label("Keep zoom").check()
    page.keyboard.press("z")
    expect(image).to_have_js_property("naturalWidth", SIZE[0])
    page.mouse.move(400, 275)
    page.mouse.down()
    page.mouse.move(500, 355)
    page.mouse.up()
    page.keyboard.press("ArrowRight")
    expect(page.locator("#viewDialog")).to_have_attribute("data-photo-id", str(second))
    expect(image).to_have_js_property("naturalWidth", SIZE[0])
    assert reads == [first, second]
    run.evaluate("run => { run.armed = true; }")
    return run, reads


# Both timestamps come from the browser. The second consecutive animation
# frame gives the browser a chance to paint the first one. Playwright's
# polling interval and the Python round trip are outside the measurement.
_MONITOR = """({first, second, width}) => {
    const dialog = document.getElementById('viewDialog');
    const body = document.getElementById('dialogBody');
    const run = {times: []};
    window.addEventListener('keydown', event => {
        if (!run.armed || !['ArrowLeft', 'ArrowRight'].includes(event.key)) return;
        const id = event.key === 'ArrowLeft' ? first : second;
        const start = performance.now();
        let ready = false;
        function frame() {
            const img = body.querySelector('.lv-stage img');
            if (!img?.complete || img.naturalWidth !== width || !img.getClientRects().length) {
                run.error = 'Original disappeared';
                return;
            }
            const matrix = new DOMMatrix(getComputedStyle(img).transform);
            const fit = Math.min(img.clientWidth / img.naturalWidth, img.clientHeight / img.naturalHeight);
            if (matrix.e !== 100 || matrix.f !== 80 || Math.abs(matrix.a * fit * devicePixelRatio - 1) > 0.001) {
                run.error = 'Lost locked zoom or pan';
                return;
            }
            if (body.querySelector('.lv-controls [role=status]')?.textContent) {
                run.error = 'Showed loading or failure status for a warm original';
                return;
            }
            const current = dialog.dataset.photoId === String(id) && !body.inert &&
                img.src.includes('/' + id + '/original?');
            if (current && ready) {
                run.times.push(performance.now() - start);
                return;
            }
            ready = current;
            requestAnimationFrame(frame);
        }
        requestAnimationFrame(frame);
    }, {capture:true});
    return run;
}"""


def test_warm_original_switch_latency(live_server, page, tmp_path, browser_name):
    run, reads = _warm_pair(live_server, page, tmp_path)
    for step in range(SWITCHES):
        page.keyboard.press("ArrowRight" if step % 2 else "ArrowLeft")
        page.wait_for_function("([run, step]) => run.times.length > step || run.error",
                               arg=[run, step], timeout=5000)
        assert not run.evaluate("run => run.error"), (step, run.json_value())
    times = run.json_value()["times"]
    assert len(times) == SWITCHES
    median = statistics.median(times)
    p95 = sorted(times)[math.ceil(0.95 * len(times)) - 1]
    metrics = {
        "browser": browser_name, "switches": len(times), "extra_original_requests": len(reads) - 2,
        "median_ms": round(median, 1), "p95_ms": round(p95, 1), "max_ms": round(max(times), 1),
    }
    print("\n" + json.dumps(metrics), flush=True)
    assert len(reads) == 2, reads
    assert median <= MEDIAN_BUDGET_MS, metrics
    assert p95 <= P95_BUDGET_MS, metrics
