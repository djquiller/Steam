"""导出离线大屏：把图表库、全部分析结果和接口逻辑内嵌进一个 HTML 文件，双击即可打开，不需要后端、不请求网络。

导出后在无网络的无头 Chromium 里打开导出的文件，按 1920×1080 逐个 Tab 截图，同时检查每页都画出图表、没有报错。
"""

import argparse
import json
import sys
from pathlib import Path

from ..common.bootstrap import DATA, ROOT, environment
from .app import FILE_CODES, GAMES, PAGE, SCRIPT, load_results

OUT = ROOT / "docs/refs/dashboard"
NAME = "steam-dashboard.html"
OFFLINE = "offline.js"
TAG = f'<script src="/{SCRIPT}"></script>'
SIZE = {"width": 1920, "height": 1080}


def _inline(code, label):
    if "</script" in code.lower():
        raise ValueError(f"{label} 含有 </script，不能内嵌。")
    return f"<script>\n{code}\n</script>"


def build(data, page=PAGE):
    """返回离线页面的 HTML。结果缺任何一项时拒绝导出，提交的材料必须完整。"""
    bodies = load_results(data)
    missing = [code for code in (*FILE_CODES, GAMES) if code not in bodies]
    if missing:
        raise RuntimeError(f"分析结果不完整，缺少 {'、'.join(missing)}，请先运行分析。")
    page = Path(page)
    html = page.read_text(encoding="utf-8")
    if html.count(TAG) != 1:
        raise ValueError(f"页面里应恰好有一处 {TAG}。")
    payload = {"bodies": {code: json.loads(bodies[code]) for code in FILE_CODES},
               "games": json.loads(bodies[GAMES])}
    # JSON 里的 </ 转义成 <\/，避免提前结束 script 元素。
    blob = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).replace("</", "<\\/")
    scripts = "\n".join([
        _inline((page.parent / SCRIPT).read_text(encoding="utf-8"), SCRIPT),
        f"<script>window.OFFLINE_DATA = {blob};</script>",
        _inline((page.parent / OFFLINE).read_text(encoding="utf-8"), OFFLINE),
    ])
    return html.replace(TAG, scripts)


def capture(path, folder, scale=1):
    """在断网的无头 Chromium 里打开离线页面，逐个 Tab 截图。返回截图路径；任何一页出错就抛异常。"""
    from playwright.sync_api import sync_playwright

    folder.mkdir(parents=True, exist_ok=True)
    problems, shots = [], []
    with sync_playwright() as p:
        browser = p.chromium.launch()
        try:
            context = browser.new_context(viewport=SIZE, device_scale_factor=scale, reduced_motion="reduce")
            # 离线页面只允许读本地文件，其余请求一律拦下并记为问题。
            context.route("**/*", lambda route: route.continue_() if route.request.url.startswith("file:")
                          else (problems.append(f"请求了 {route.request.url}"), route.abort()))
            page = context.new_page()
            page.on("console", lambda m: m.type == "error" and problems.append(f"控制台错误：{m.text}"))
            page.on("pageerror", lambda e: problems.append(f"脚本错误：{e}"))
            page.goto(path.resolve().as_uri())
            page.wait_for_function("document.querySelectorAll('#kpis .kpi').length > 0")
            tabs = page.eval_on_selector_all("#tabs [role=tab]", "bs => bs.map(b => [b.id.replace(/^tab-/, ''), b.textContent.trim()])")
            for number, (key, label) in enumerate(tabs, 1):
                page.click(f"#tab-{key}")
                panel = "#stage [role=tabpanel]:not([hidden])"
                page.wait_for_function(f"document.querySelector('{panel}') && document.querySelector('{panel}').children.length > 0")
                if page.query_selector(f"{panel} .state"):
                    problems.append(f"{label}：{page.inner_text(f'{panel} .state')}")
                if key == "recommender":
                    page.wait_for_selector(f"{panel} .list tbody tr")
                page.wait_for_timeout(1500)
                shot = folder / f"{number:02d}-{key}.png"
                page.screenshot(path=str(shot))
                shots.append(shot)
        finally:
            browser.close()
    if problems:
        raise RuntimeError("离线页面检查未通过：\n" + "\n".join(problems))
    return shots


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=OUT, help="输出目录，默认 docs/refs/dashboard")
    parser.add_argument("--scale", type=int, default=1, choices=(1, 2), help="截图像素倍率")
    args = parser.parse_args()
    try:
        with environment():
            html = build(DATA)
            args.out.mkdir(parents=True, exist_ok=True)
            target = args.out / NAME
            target.write_text(html, encoding="utf-8")
            shots = capture(target, args.out / "screenshots", args.scale)
    except (OSError, RuntimeError, ValueError, KeyError) as exc:
        print(f"导出失败。{exc}", file=sys.stderr)
        return 1
    print(f"离线大屏：{target}（{target.stat().st_size / 1e6:.1f} MB）")
    print(f"截图 {len(shots)} 张：{args.out / 'screenshots'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
