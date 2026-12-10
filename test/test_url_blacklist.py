# 链接黑名单：2026-12-10，http://m.weibo.cn/client/version 是微博客户端
# 版本检测地址，不应当作微博作品解析，命中后静默丢弃，不解析、不回复。
from plugins.parse.handlers import _extract_parse_urls
from services.parser import is_blacklisted_url


def test_blacklisted_exact_and_variants():
    assert is_blacklisted_url("http://m.weibo.cn/client/version")
    assert is_blacklisted_url("https://m.weibo.cn/client/version")
    assert is_blacklisted_url("HTTP://M.WEIBO.CN/client/version")
    assert is_blacklisted_url("http://m.weibo.cn/client/version/")
    assert is_blacklisted_url("http://m.weibo.cn/client/version?foo=1")
    assert is_blacklisted_url("http://m.weibo.cn/client/version/sub")


def test_not_blacklisted():
    assert not is_blacklisted_url(None)
    assert not is_blacklisted_url("")
    assert not is_blacklisted_url("https://m.weibo.cn/detail/123456")
    assert not is_blacklisted_url("https://weibo.com/123456/AbCdEf")
    assert not is_blacklisted_url("https://v.douyin.com/3UCitJAfVNo/")


def test_extract_only_blacklisted_is_silent():
    urls, only_blacklisted = _extract_parse_urls("http://m.weibo.cn/client/version")
    assert urls == []
    assert only_blacklisted is True


def test_extract_mixed_keeps_real_url():
    urls, only_blacklisted = _extract_parse_urls(
        "http://m.weibo.cn/client/version https://v.douyin.com/3UCitJAfVNo/"
    )
    assert urls == ["https://v.douyin.com/3UCitJAfVNo/"]
    assert only_blacklisted is False


def test_extract_no_platform_url():
    urls, only_blacklisted = _extract_parse_urls("hello world")
    assert urls == []
    assert only_blacklisted is False
