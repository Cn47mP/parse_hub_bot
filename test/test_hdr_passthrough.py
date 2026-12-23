# HDR 直通（/cfg「HDR 视频直通」，2026-12-23 用户决定）：
# 开关开时 HDR 视频原样发送不转码；关时照旧转 H.264。
# 判定靠 probe 的色彩字段（PQ/HLG 传递函数、杜比视界、BT.2020+10bit）。

import asyncio
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

os.environ.setdefault("BOT_TOKEN", "123456:hdr-test-token")
os.environ.setdefault("API_ID", "123456")
os.environ.setdefault("API_HASH", "hdr-test-hash")

from utils.media_probe import ProbeResult, _parse_probe_json
from utils.media_video import VideoProcessor, is_hdr_video

needs_ffmpeg = pytest.mark.skipif(
    shutil.which("ffmpeg") is None or shutil.which("ffprobe") is None,
    reason="需要 ffmpeg/ffprobe",
)


def _probe(**kwargs) -> ProbeResult:
    return ProbeResult(format_name="mov,mp4", has_video=True, **kwargs)


@pytest.mark.parametrize(
    "kwargs,expected",
    [
        # PQ / HLG 传递函数本身就是 HDR
        ({"video_codec": "hevc", "video_pix_fmt": "yuv420p10le",
          "video_color_primaries": "bt2020", "video_color_transfer": "smpte2084"}, True),
        ({"video_codec": "hevc", "video_pix_fmt": "yuv420p10le",
          "video_color_primaries": "bt2020", "video_color_transfer": "arib-std-b67"}, True),
        # 杜比视界 side data
        ({"video_codec": "hevc", "video_dolby_vision": True}, True),
        # BT.2020 + 10bit（传递函数缺失时兜底）
        ({"video_codec": "hevc", "video_pix_fmt": "yuv420p10le",
          "video_color_primaries": "bt2020"}, True),
        # BT.2020 8bit 可能是 SDR 广色域，不算 HDR
        ({"video_codec": "hevc", "video_pix_fmt": "yuv420p",
          "video_color_primaries": "bt2020", "video_color_transfer": "bt709"}, False),
        # 普通 SDR
        ({"video_codec": "h264", "video_pix_fmt": "yuv420p",
          "video_color_primaries": "bt709", "video_color_transfer": "bt709"}, False),
        ({"video_codec": "hevc", "video_pix_fmt": "yuv420p"}, False),
    ],
)
def test_is_hdr_video(kwargs, expected) -> None:
    assert is_hdr_video(_probe(**kwargs)) is expected


def test_probe_parses_color_fields() -> None:
    raw = json.dumps({
        "format": {"format_name": "mov,mp4", "duration": "6.0"},
        "streams": [{
            "codec_type": "video", "codec_name": "hevc", "profile": "Main 10",
            "pix_fmt": "yuv420p10le", "width": 1280, "height": 720,
            "color_primaries": "bt2020", "color_transfer": "smpte2084",
            "color_space": "bt2020nc",
            "side_data_list": [{"side_data_type": "Dolby Vision Metadata"}],
        }],
    })
    result = _parse_probe_json(raw)
    assert result.video_color_primaries == "bt2020"
    assert result.video_color_transfer == "smpte2084"
    assert result.video_color_space == "bt2020nc"
    assert result.video_dolby_vision is True
    assert is_hdr_video(result) is True


def test_hdr_passthrough_setting_default_off_and_switch_registered() -> None:
    from plugins.settings.models import BOOL_SWITCH_MAP
    from repo.settings.schema import DEFAULT_SETTINGS_CONFIG

    assert DEFAULT_SETTINGS_CONFIG.hdr_passthrough is False
    switch = BOOL_SWITCH_MAP["hp"]
    assert switch.field == "hdr_passthrough"


def test_cache_key_separates_hdr_passthrough() -> None:
    from plugins.parse.parse_flow import cache_key_url
    from repo.settings.schema import SettingsConfig

    url = "https://example.com/v/1"
    off = cache_key_url(url, SettingsConfig())
    on = cache_key_url(url, SettingsConfig(hdr_passthrough=True))
    assert "#hdr_passthrough=1" not in off
    assert on == off + "#hdr_passthrough=1"


def _make_hdr_video(path: Path, *, container_args: list[str] | None = None) -> Path:
    cmd = [
        "ffmpeg", "-y", "-v", "error",
        "-f", "lavfi", "-i", "testsrc=duration=2:size=320x240:rate=30",
        "-f", "lavfi", "-i", "sine=frequency=440:duration=2",
        "-map", "0:v", "-map", "1:a",
        "-c:v", "libx265", "-profile:v", "main10", "-preset", "ultrafast",
        "-x265-params",
        "hdr10=1:colorprim=bt2020:transfer=smpte2084:colormatrix=bt2020nc:"
        "master-display=G(13250,34500)B(7500,3000)R(34000,16000)WP(15635,16450)L(10000000,50):"
        "max-cll=1000,400",
        "-pix_fmt", "yuv420p10le", "-tag:v", "hvc1",
        "-c:a", "aac", "-ac", "2", "-shortest",
        *(container_args or ["-movflags", "+faststart"]),
        str(path),
    ]
    subprocess.run(cmd, check=True, timeout=120)
    return path


def _video_stream(path: Path) -> dict:
    out = subprocess.run(
        ["ffprobe", "-v", "error", "-select_streams", "v:0",
         "-show_entries", "stream=codec_name,pix_fmt,color_transfer",
         "-of", "json", str(path)],
        capture_output=True, text=True, check=True, timeout=30,
    )
    return json.loads(out.stdout)["streams"][0]


@needs_ffmpeg
def test_hdr_passthrough_keeps_original(tmp_path: Path) -> None:
    src = _make_hdr_video(tmp_path / "hdr.mp4")
    processor = VideoProcessor(tmp_path / "out", logger=lambda *a, **k: None,
                               hdr_passthrough=True)
    result = asyncio.run(processor.process_video(src))
    assert result.output_paths == [src]  # 原文件直通，零处理
    stream = _video_stream(result.output_paths[0])
    assert stream["codec_name"] == "hevc"
    assert stream["color_transfer"] == "smpte2084"


@needs_ffmpeg
def test_hdr_passthrough_remux_keeps_hdr(tmp_path: Path) -> None:
    # 非 mp4 容器只换壳：视频 copy，HDR 元数据保留
    src = _make_hdr_video(tmp_path / "hdr.mkv", container_args=[])
    processor = VideoProcessor(tmp_path / "out", logger=lambda *a, **k: None,
                               hdr_passthrough=True)
    result = asyncio.run(processor.process_video(src))
    out = result.output_paths[0]
    assert out.suffix == ".mp4"
    stream = _video_stream(out)
    assert stream["codec_name"] == "hevc"
    assert stream["pix_fmt"] == "yuv420p10le"
    assert stream["color_transfer"] == "smpte2084"


@needs_ffmpeg
def test_hdr_switch_off_transcodes_to_h264(tmp_path: Path) -> None:
    src = _make_hdr_video(tmp_path / "hdr.mp4")
    processor = VideoProcessor(tmp_path / "out", logger=lambda *a, **k: None,
                               hdr_passthrough=False)
    result = asyncio.run(processor.process_video(src))
    stream = _video_stream(result.output_paths[0])
    assert stream["codec_name"] == "h264"
    assert stream["pix_fmt"] == "yuv420p"


def _dash_stream(sid: int, codecs: str, url: str, **kw) -> dict:
    return {"id": sid, "codecs": codecs, "mimeType": "video/mp4",
            "baseUrl": url, "width": 3840, "height": 1920, "bandwidth": 1000, **kw}


def test_bilibili_select_prefers_hdr_when_enabled() -> None:
    from parsers.fork_bilibili import select_dash_pair

    videos = [
        _dash_stream(125, "hev1.2.4.L156.90", "https://x/hdr.m4s"),
        _dash_stream(80, "avc1.640032", "https://x/avc.m4s"),
    ]
    audios = [{"id": 30280, "codecs": "mp4a.40.2", "mimeType": "audio/mp4",
               "baseUrl": "https://x/a.m4a", "bandwidth": 100}]
    sizes = dict.fromkeys(("https://x/hdr.m4s", "https://x/avc.m4s", "https://x/a.m4a"), 10)

    pair = select_dash_pair(videos, audios, sizes, prefer_hdr=True)
    assert pair is not None and pair[0]["id"] == 125
    # 开关关：照旧 AVC 1080p，不拿 HDR
    pair = select_dash_pair(videos, audios, sizes)
    assert pair is not None and pair[0]["id"] == 80
    # HDR 流不可达：回退 AVC，不整单失败
    sizes["https://x/hdr.m4s"] = 0
    pair = select_dash_pair(videos, audios, sizes, prefer_hdr=True)
    assert pair is not None and pair[0]["id"] == 80


def test_bilibili_short_url_resolves_via_warp(monkeypatch) -> None:
    from parsers.fork_bilibili import ForkBiliParse

    async def fake_resolve(url: str) -> str:
        return ("https://www.bilibili.com/video/BV1rp4y1e745"
                "?buvid=xxx&p=2&share_source=COPY")

    monkeypatch.setattr(
        ForkBiliParse, "_resolve_short_url_via_warp", staticmethod(fake_resolve)
    )
    parser = ForkBiliParse.__new__(ForkBiliParse)
    parser.proxy = None
    raw = asyncio.run(parser.get_raw_url("https://b23.tv/3f5Tn77"))
    assert raw == "https://www.bilibili.com/video/BV1rp4y1e745?p=2"


def test_bilibili_cdn_host_rank_prefers_akamai() -> None:
    from parsers.fork_bilibili import _cdn_host_rank

    urls = [
        "https://upos-sz-mirrorcosov.bilivideo.com/x.m4s",
        "https://upos-hz-mirrorakam.akamaized.net/x.m4s",
        "https://upos-sz-mirrorcf1ov.bilivideo.com/x.m4s",
    ]
    ordered = sorted(urls, key=_cdn_host_rank)
    assert "akamaized" in ordered[0]
    assert "mirrorcosov" in ordered[-1]


def test_youtube_hdr_format_selection(monkeypatch) -> None:
    from parsers.fork_bilibili import reset_hdr_passthrough, set_hdr_passthrough
    from parsers.fork_youtube import ForkYtbVideoParseResult

    result = ForkYtbVideoParseResult.__new__(ForkYtbVideoParseResult)
    result.hdr_passthrough = False
    token = set_hdr_passthrough(True)
    try:
        args = result.cli_args
    finally:
        reset_hdr_passthrough(token)
    assert "dynamic_range=HDR10" in args[args.index("-f") + 1]
    assert "height<=1080" in args[args.index("-f") + 1]
    # 开关关：上游原选流（偏好 h264）
    args_off = result.cli_args
    assert "+codec:h264,filesize~500M" in args_off


def test_youtube_parser_defaults_to_warp(monkeypatch) -> None:
    import parsers.fork_youtube as fy

    monkeypatch.setattr(fy, "_warp_proxy", lambda: "socks5://127.0.0.1:40000")
    assert fy.ForkYtbParse().proxy == "socks5://127.0.0.1:40000"
    assert fy.ForkYtbParse(proxy="socks5://x:1").proxy == "socks5://x:1"


def test_pipeline_download_step_injects_hdr_context(tmp_path, monkeypatch) -> None:
    # 回归（2026-12-23 实测）：HDR 开关只注入解析段时，YouTube 的
    # yt-dlp 选流参数在下载段求值读到默认 False，下载了 H.264 SDR。
    # pipeline 下载段必须按本任务配置再注入一次。
    from types import SimpleNamespace
    from typing import Any, cast

    from parsehub import DownloadResult
    from parsehub.types import VideoRef

    import services.pipeline as pipeline_mod
    from parsers.fork_bilibili import hdr_passthrough_enabled
    from parsers.fork_youtube import ForkYtbVideoParseResult
    from services.pipeline import ParsePipeline

    seen: dict[str, Any] = {}

    class _Reporter:
        async def report(self, text: str) -> None:
            pass

        async def report_error(self, stage: str, error: Exception) -> None:
            raise AssertionError(error)

        async def dismiss(self) -> None:
            pass

    class _Result:
        media = [VideoRef(url="https://example.com/v.mp4")]

        async def download(self, staging, **kwargs):
            seen["enabled"] = hdr_passthrough_enabled()
            yt_result = ForkYtbVideoParseResult.__new__(ForkYtbVideoParseResult)
            seen["cli_args"] = yt_result.cli_args
            out = Path(staging) / "v.mp4"
            out.write_bytes(b"v" * 2048)
            return DownloadResult(SimpleNamespace(path=out), Path(staging))

    async def _noop(*a: Any, **k: Any) -> None:
        return None

    monkeypatch.setattr(pipeline_mod.lanes, "acquire_backlog", _noop)
    monkeypatch.setattr(pipeline_mod.lanes, "acquire_download", _noop)
    monkeypatch.setattr(pipeline_mod.lanes, "release_download", lambda: None)
    monkeypatch.setattr(pipeline_mod.lanes, "release_backlog", lambda: None)
    monkeypatch.setattr(pipeline_mod.bs, "download_dir", tmp_path)
    monkeypatch.setattr(
        type(pipeline_mod.pl_cfg), "roll_downloader_proxy", lambda self, platform: None
    )

    pipe = ParsePipeline(
        "https://www.youtube.com/watch?v=x",
        "https://www.youtube.com/watch?v=x",
        cast(Any, _Reporter()),
        singleflight=False,
        hdr_passthrough=True,
        t=lambda s: s,
    )
    ps = SimpleNamespace(get_platform_or_none=lambda url: SimpleNamespace(id="youtube"))
    result = asyncio.run(pipe._download_step(cast(Any, ps), cast(Any, _Result())))

    assert result is not None
    assert seen["enabled"] is True
    args = seen["cli_args"]
    assert "dynamic_range=HDR10" in args[args.index("-f") + 1]
    # 下载段结束不泄漏上下文
    assert hdr_passthrough_enabled() is False


def test_youtube_hdr_flag_survives_parse_context() -> None:
    """下载在解析上下文外执行，开关状态须存进结果对象。"""
    from parsers.fork_youtube import ForkYtbVideoParseResult

    result = ForkYtbVideoParseResult.__new__(ForkYtbVideoParseResult)
    result.hdr_passthrough = True
    assert "dynamic_range=HDR10" in result.cli_args[result.cli_args.index("-f") + 1]


def test_bilibili_select_never_picks_dolby_vision_126() -> None:
    # 用户决定不做 DV：126 不取，有 125 选 125，只有 126 回退 AVC
    from parsers.fork_bilibili import select_dash_pair

    audios = [{"id": 30280, "codecs": "mp4a.40.2", "mimeType": "audio/mp4",
               "baseUrl": "https://x/a.m4a", "bandwidth": 100}]
    videos = [
        _dash_stream(126, "dvh1.08.06", "https://x/dv.m4s"),
        _dash_stream(125, "hev1.2.4.L156.90", "https://x/hdr.m4s"),
        _dash_stream(80, "avc1.640032", "https://x/avc.m4s"),
    ]
    sizes = dict.fromkeys(
        ("https://x/dv.m4s", "https://x/hdr.m4s", "https://x/avc.m4s", "https://x/a.m4a"), 10
    )
    pair = select_dash_pair(videos, audios, sizes, prefer_hdr=True)
    assert pair is not None and pair[0]["id"] == 125

    pair = select_dash_pair([videos[0], videos[2]], audios, sizes, prefer_hdr=True)
    assert pair is not None and pair[0]["id"] == 80


def test_youtube_formats_hdr_only_detection() -> None:
    from parsers.fork_youtube import _formats_hdr_only

    hdr = {"formats": [
        {"vcodec": "av01.0.09M.10", "dynamic_range": "HDR10"},
        {"vcodec": "none", "dynamic_range": "SDR"},
    ]}
    assert _formats_hdr_only(hdr) is True
    mixed = {"formats": [
        {"vcodec": "av01.0.09M.10", "dynamic_range": "HDR10"},
        {"vcodec": "avc1.640028", "dynamic_range": "SDR"},
    ]}
    assert _formats_hdr_only(mixed) is False
    assert _formats_hdr_only(None) is False
    assert _formats_hdr_only({"formats": []}) is False


def test_status_reporter_suffix_survives_progress() -> None:
    from types import SimpleNamespace
    from typing import Any, cast

    from plugins.parse.reporters import MessageStatusReporter

    sent: list[str] = []
    reporter = MessageStatusReporter(
        cast(Any, SimpleNamespace()),
        cast(Any, SimpleNamespace()),
        t=cast(Any, lambda s: s),
        config=cast(Any, SimpleNamespace(noprogress=False)),
    )

    async def fake_edit(text: str, **kwargs: Any) -> None:
        sent.append(text)

    reporter._edit_text = fake_edit  # type: ignore[method-assign]
    reporter.set_status_suffix("\n\nHDR 提示")

    async def main() -> None:
        await reporter.report("下 载 中...")
        await asyncio.sleep(0.05)
        await reporter.report("下载中 50%")
        await asyncio.sleep(0.05)
        await reporter.dismiss()

    asyncio.run(main())
    assert sent and all(t.endswith("HDR 提示") for t in sent)


def test_pipeline_hdr_notice_after_download(tmp_path, monkeypatch) -> None:
    # 单 URL 平台下载后探测到 HDR + 开关关 → 状态后缀挂提示；
    # 开关开则不挂。
    from types import SimpleNamespace
    from typing import Any, cast

    import services.pipeline as pipeline_mod
    from services.pipeline import HDR_DETECTED_NOTICE, ParsePipeline
    from utils.media_probe import ProbeResult

    async def fake_probe(path):
        return ProbeResult(
            format_name="mov,mp4", has_video=True, duration=10.0,
            video_codec="hevc", video_color_primaries="bt2020",
            video_color_transfer="smpte2084",
        )

    monkeypatch.setattr(pipeline_mod, "probe_file", fake_probe)
    media = tmp_path / "v.mp4"
    media.write_bytes(b"v" * 2048)
    download = SimpleNamespace(media=[SimpleNamespace(path=media)])

    for hdr_on, expected in ((False, HDR_DETECTED_NOTICE), (True, None)):
        suffixes: list[str] = []

        class _Reporter:
            def set_status_suffix(self, suffix: str, _suffixes: list[str] = suffixes) -> None:
                _suffixes.append(suffix)

            async def report(self, text: str) -> None:
                pass

            async def report_error(self, stage: str, error: Exception) -> None:
                pass

            async def dismiss(self) -> None:
                pass

        pipe = ParsePipeline(
            "https://example.com/1", "https://example.com/1",
            cast(Any, _Reporter()), singleflight=False,
            hdr_passthrough=hdr_on, t=lambda s: s,
        )
        asyncio.run(pipe._maybe_hdr_notice_after_download(cast(Any, download)))
        assert suffixes == ([expected] if expected else [])
