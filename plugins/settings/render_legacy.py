from itertools import batched

from easy_ai18n import PreLocaleSelector
from parsehub.types import Platform
from pyrogram.enums import ButtonStyle
from pyrogram.types import InlineKeyboardButton as Ikb
from pyrogram.types import InlineKeyboardMarkup as Ikm

from plugins.settings.models import (
    BOOL_SWITCHES,
    PARSE_MODE_COMMANDS,
    QUALITY_LABELS,
    CfgAction,
    CfgPage,
    SettingsViewModel,
)
from plugins.settings.render import cfg_page_label, reply_bool_style
from plugins.settings.target import cfg_callback_data
from repo.settings import ParseMode

# cfg_page_label / reply_bool_style 的单一来源在 plugins.settings.render,
# 此处 import 即 re-export, 保持原 import 路径可用。


def build_cfg_markup(_t: PreLocaleSelector, vm: SettingsViewModel, page: CfgPage = CfgPage.MAIN) -> Ikm:
    if vm.target is None:
        return build_cfg_target_markup(vm)
    if page == CfgPage.PLATFORM:
        return build_cfg_platform_markup(_t, vm)
    return build_cfg_main_markup(_t, vm)


def build_cfg_target_markup(vm: SettingsViewModel) -> Ikm:
    # 用 cfg_callback_data 统一编码：个人类目标带 user_id，
    # 旧版手工拼装漏了它，restore 时只能回退到点击者。
    return Ikm(
        [
            [
                Ikb(
                    option.label,
                    callback_data=cfg_callback_data(CfgAction.SELECT_TARGET, CfgPage.MAIN.value, option.target),
                )
            ]
            for option in vm.target_options
        ]
    )


def build_cfg_main_markup(_t: PreLocaleSelector, vm: SettingsViewModel) -> Ikm:
    rows: list[list[Ikb]] = []
    mode_map = PARSE_MODE_COMMANDS
    if "default_mode" in vm.allowed_fields:
        rows.append([Ikb(_t("默认解析模式"), callback_data="placeholder", style=ButtonStyle.PRIMARY)])
        rows.append(
            [
                Ikb(
                    label,
                    callback_data=cfg_callback_data(CfgAction.SET_MODE, value.value, vm.target),
                    style=ButtonStyle.PRIMARY if value == vm.config.default_mode else ButtonStyle.DEFAULT,
                )
                for value in ParseMode
                for label in [mode_map[value]]
            ]
        )

    if "video_quality" in vm.allowed_fields:
        rows.append([Ikb(_t("视频画质"), callback_data="placeholder", style=ButtonStyle.PRIMARY)])
        rows.append(
            [
                Ikb(
                    _t(label),
                    callback_data=cfg_callback_data(CfgAction.SET_QUALITY, value, vm.target),
                    style=ButtonStyle.PRIMARY
                    if str(vm.config.video_quality) == value
                    else ButtonStyle.DEFAULT,
                )
                for value, label in QUALITY_LABELS.items()
            ]
        )
    if "disabled_platforms" in vm.allowed_fields:
        rows.append(
            [
                Ikb(
                    cfg_page_label(_t, CfgPage.PLATFORM),
                    callback_data=cfg_callback_data(CfgAction.OPEN_PAGE, CfgPage.PLATFORM.value, vm.target),
                )
            ]
        )

    switches = [switch for switch in BOOL_SWITCHES if switch.field in vm.allowed_fields]
    buttons = [
        Ikb(
            switch.label[_t.locale],
            callback_data=cfg_callback_data(CfgAction.TOGGLE_BOOL, switch.code, vm.target),
            style=reply_bool_style(switch.get_value(vm.config)),
        )
        for switch in switches
    ]
    rows.extend([list(row) for row in batched(buttons, 2)])
    rows.append([build_done_button(_t, vm)])

    return Ikm(rows)


def build_cfg_platform_markup(_t: PreLocaleSelector, vm: SettingsViewModel) -> Ikm:
    ikbs = [
        Ikb(
            p.display_name,
            callback_data=cfg_callback_data(CfgAction.TOGGLE_PLATFORM, p.id, vm.target),
            style=ButtonStyle.DANGER if p.id in vm.config.disabled_platforms else ButtonStyle.SUCCESS,
        )
        for p in list(Platform)
    ]
    rows = [list(row) for row in batched(ikbs, 2)]
    rows.append(
        [
            Ikb(_t("返回"), callback_data=cfg_callback_data(CfgAction.OPEN_PAGE, CfgPage.MAIN.value, vm.target)),
            build_done_button(_t, vm),
        ]
    )
    return Ikm(rows)


def build_done_button(_t: PreLocaleSelector, vm: SettingsViewModel) -> Ikb:
    return Ikb(
        _t("完成"),
        callback_data=cfg_callback_data(CfgAction.DONE, CfgPage.MAIN.value, vm.target),
        style=ButtonStyle.PRIMARY,
    )
