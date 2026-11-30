"""Robinhood tokenized stocks and their trading week.

Robinhood Chain stock tokens are beacon proxies of one beacon
(``STOCK_TOKEN_BEACON``); every listed token shares that 283-byte runtime
code. ``TOKENIZED_STOCKS`` lists the USDG-paired tokens whose code matched on
2026-11-30. A newer listing needs adding here; until then it is priced like
any other token (300 wall-clock seconds of anchor freshness).

The underlying market trades Sunday 20:00 to Friday 20:00 America/New_York
(Robinhood 24 Hour Market). Outside that week no reference price moves, so a
stock's USD anchor ages only while the market is open. Exchange holidays are
not modeled: they count as open time, which only makes anchors expire sooner.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

STOCK_TOKEN_BEACON = "0xe10b6f6b275de231345c20d14ab812db62151b00"  # gitleaks:allow (contract address)

_NEW_YORK = ZoneInfo("America/New_York")
# Longer than any closed stretch; older marks are stale however counted.
_MAX_SPAN_S = 8 * 86_400

TOKENIZED_STOCKS = frozenset({
    "0x03bc731ffb162cdd7b98d3c6542bfc291126075d",
    "0x03dfbbe0ac4e7bcdafd08ed41a400326b77d8c80",
    "0x0594134df3f171a354d9c85ebd65b7a6148f6d09",
    "0x05a3d1cd21d0c88145e82600e62e7e496e0f222b",
    "0x05b37fb53a299a1b874a619e1c4c404d52c36f4c",
    "0x072f979c2cac8e1391b0162a87fee094bf8744a0",
    "0x07c44da0848960bff894f17584db8b2f60b2409e",
    "0x0c3260af4b8f13a69c4c2dfb84fd667890cdfa14",
    "0x0e6e67ba88e7b5d9b67636a215c76779b948de79",
    "0x116f00968269b7bfbad4109ce591d6e74c0601d4",
    "0x117cc2133c37b721f49de2a7a74833232b3b4c0c",
    "0x12f190a9f9d7d37a250758b26824b97ce941bf54",
    "0x156e175dd063a8ce274c50654ef40e0032b3fbcf",
    "0x15cd20759ce7f3285c29a319de2d1a2e098c6f43",
    "0x1af6446f07eb1d97c546afc8c9544cbdf3ad5137",
    "0x1b0e319c6a659f002271b69db8a7df2f911c153e",
    "0x1d11f0496982706c5e14a514d4e79f2e6bde4516",
    "0x232b8ed6377be97813853b0ac104c4cda8378d1b",
    "0x25c288e6d899b9bc30160965ad9644c67e73be0c",
    "0x27c99fbde9d0d2aa4f4bfb4943f237843ddf6958",
    "0x28babd556b60e53663b8615036479a29c2cdd1bf",
    "0x2d427692e928fa156ec22acfabafa0447c5805b7",
    "0x2e0847e8910a9732eb3fb1bb4b70a580adad4fe3",
    "0x2fdaa4604f10f4ae7f66fa48a174bcd25b1ece20",
    "0x322f0929c4625ed5bad873c95208d54e1c003b2d",
    "0x329fcaceb9ad6f9580dd5f643fed0646900d043c",
    "0x348be1a8663f15edde5cdf8a96bb69078f7ab6fd",
    "0x36046893810a7e7fce501229d57dc3fc8c8716d0",
    "0x3b14c39e89d60d627b42a1a4ca45b5bb45fc12e2",
    "0x3fb8976980d486084b2eb4a404bd12e72823958f",
    "0x408c14038a04f7bd235329e26d2bf569ee20e250",
    "0x411efb0e7f985935daec3d4c3ebaea0d0ad7d89f",
    "0x41f4267525a8aff329540ef24fd83d9044758b33",
    "0x43b07d15ce533bec5476d70c22a78a1b2b662155",
    "0x47f93d52cbec7c6d2cfc080e154002370a60daea",
    "0x48e39e56acdba37b09020c0b734a613c9a2f100a",
    "0x4a0e65a3eccec6dbe60ae065f2e7bb85fae35eea",
    "0x4d21483a44bf67a86b77e3da301411880797d452",
    "0x4e62068525ab11fe768e29dfd00ef909b9803016",
    "0x4ea005168d7f09a7a0ba9d1def21a479950e44c2",
    "0x501b1b3b79750313ad2c4cccd08586c4c17d7283",
    "0x521cf887e6531c6f667b5bc4d896e5d9bfe8eb2e",
    "0x52d50d0280ad1054b43f052bd70a49a212a1b128",
    "0x558378e000d634a36593e338ebacdd6207640efe",
    "0x58ffe4a942d3885baa22d7520691f611ef09e7aa",
    "0x59818904ab4ce163b3ce4ffb64f2d6ca02c434b4",
    "0x59dd09d4900c2e4b5f75b7c0d4e6796fcc234cb1",
    "0x5c90450bbb4273d7b2f17cf6917aeb237a569679",
    "0x5e81213613b6b86eab4c6c50d718d34359459786",
    "0x5f10a1c971b69e47e059e1dc91901b59b3fb49c3",
    "0x62200915e7deab1ec7f79fb246dadbb80eacddd0",
    "0x62fd0668e10d8b72339be2dcf7643001688ff13b",
    "0x6330d8c3178a418788df01a47479c0ce7ccf450b",
    "0x7066a64c24e4206cd62e83bf198c1e7eb361f51e",
    "0x75742c18bc1f1c5c5f448f4c9d9c6f66dafaaa38",
    "0x7c04e6a3368f2a1de3874f0e80d2e0a1a9915da6",
    "0x8005d266423c7ea827372c9c864491e5786600ea",
    "0x80e10255a83b257f5a8674d363f547842aa53b8e",
    "0x822cc93ffd030293e9842c30bbd678f530701867",
    "0x84cab63bc87912e71ad199ff14a0ba45de68fef8",
    "0x86923f96303d656e4aa86d9d42d1e57ad2023fdc",
    "0x894e1ec2d74ffe5aef8dc8a9e84686accb964f2a",
    "0x92fd66527192e3e61d4ddd13322aa222de86f9b5",
    "0x93dbb1d2dc5d63f4abacff30485273f538df68ac",
    "0x941ae714ec6d8130c7b75d67160ca08f1e7d11dd",
    "0x9651342cea770ae9a2969ba2a52611523146aef9",
    "0x980dcf6766fa79f5cf0c4aadb3ab477ff15a9619",
    "0x98e75885157c80992a8d41b696d8c9c6fb30a926",
    "0x9a7842eded60b0fe1e03eec342c82a397c821ed0",
    "0x9ab02ead789b6903c3c44d0ed32f9c707cdf12fd",
    "0x9bff87700337babf5099e99f322f888dafb1d551",
    "0x9d9c6684f596f66a64c030b93a886d51fd4d7931",
    "0x9e7abd3c9139d14e4c86dce0e455aab7a0c2fb3e",
    "0xa30fa36db767ad9ed3f7a60fc79526fb4d56d344",
    "0xa45abdc77918f7b9199b022eee400c0bc5712bd2",
    "0xacef2e09adb47ad6abebad9ff06689e60615c2b6",
    "0xad25ac6c84d497db898fa1e8387bf6af3532a1c4",
    "0xae517a2903e68bd929dfd15be875f8369d53e94a",
    "0xaea445c5f3db1a462998ccc422a875a361ee5d99",
    "0xaf3d76f1834a1d425780943c99ea8a608f8a93f9",
    "0xb1bf26c1d20ff267a4f93550d1e0d06ac40a114b",
    "0xb90a19ff0af67f7779aff50a882a9cff42446400",
    "0xbbb6c29bcc3a1028a2b54310df73f4f7a3bcb373",
    "0xbbd09f72b025360fee5c928053dca6248d35be54",
    "0xbd335aa5a1693f0121a5c0ef18a080e9958da78b",
    "0xbef75684c43c4ea7bd18dd532a2244674ee8b926",
    "0xbf449977089c718c004a66c554b26b94ef3ad4de",
    "0xc0d6457c16cc70d6790dd43521c899c87ce02f35",
    "0xc72b96e0e48ecd4dc75e1e45396e26300bc39681",
    "0xc9a981fee1f9dec688bb123ccdecc63d0debfc4e",
    "0xccee82fe024c36fa15e1005ede3e9e4787e23d09",
    "0xcf364ea52787e289de6f32077834056e3e70d6a8",
    "0xcf6b2d875361be807eafa57458c80f28521f9333",
    "0xd0601ce157db5bdc3162bbac2a2c8af5320d9eec",
    "0xd5f3879160bc7c32ebb4dc785f8a4f505888de68",
    "0xd63abb2c13d7a8421a8017a712802053568e3c1d",
    "0xd917b029c761d264c6a312bbbcda868658ef86a6",
    "0xdf0992e440dd0be65bd8439b609d6d4366bf1cb5",
    "0xe0444ef8bf4ed74f74fd73686e2ddf4c1c5591e8",
    "0xe93237c50d904957cf27e7b1133b510c669c2e74",
    "0xec262a75e413fafd0df80480274532c79d42da09",
    "0xf0c4bf4c582cb3836e98394b1d4e7b7281101be8",
    "0xf23250dac154d05bb671cb0d0ebef3c635c79ce2",
    "0xf53f66751b1eff985311b693531e3290f600c410",
    "0xf6589f11bc40b669e584073f428b05562f568733",
    "0xf9b46d3d1b22199d4d1025a9cedb540a33f1a2d5",
    "0xfa78c12e6488814a0262e4e802749a4a737d5fb7",
    "0xfaf9cb261b5fcc1f404bb10cd39c5c6c1974e612",
    "0xfb2664f07b6aadd29ea7a59d8859b1aeb8645cda",
    "0xfde6b5d9bb419b10c23268c74e369abff39c0460",
    "0xff080c8ce2e5feadaca0da81314ae59d232d4afd",
})


def is_tokenized_stock(token: str | None) -> bool:
    return token is not None and token.lower() in TOKENIZED_STOCKS


def _closed_windows(start: int, end: int):
    """Yield (open, close) unix bounds of weekend closures overlapping [start, end]."""
    day = datetime.fromtimestamp(start, _NEW_YORK).date() - timedelta(days=7)
    last = datetime.fromtimestamp(end, _NEW_YORK).date()
    while day <= last:
        if day.weekday() == 4:  # Friday
            closes = datetime(day.year, day.month, day.day, 20, tzinfo=_NEW_YORK)
            sunday = day + timedelta(days=2)
            opens = datetime(sunday.year, sunday.month, sunday.day, 20, tzinfo=_NEW_YORK)
            yield int(closes.timestamp()), int(opens.timestamp())
        day += timedelta(days=1)


def open_seconds(start: int, end: int) -> int:
    """Seconds of [start, end] during which the stock market was open."""
    if end <= start:
        return max(0, end - start)
    if end - start > _MAX_SPAN_S:
        return end - start
    elapsed = end - start
    for closes, opens in _closed_windows(start, end):
        elapsed -= max(0, min(end, opens) - max(start, closes))
    return elapsed


def anchor_expiry(token: str | None, start: int, max_age: int) -> int:
    """Last unix second at which a mark made at ``start`` is still fresh."""
    if not is_tokenized_stock(token):
        return start + max_age
    remaining, cursor = max_age, start
    for closes, opens in _closed_windows(start, start + _MAX_SPAN_S):
        if opens <= cursor:
            continue
        if cursor < closes:
            if closes - cursor >= remaining:
                return cursor + remaining
            remaining -= closes - cursor
        cursor = max(cursor, opens)
    return cursor + remaining
