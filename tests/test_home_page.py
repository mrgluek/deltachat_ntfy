"""The home page: what the bot is for, the QR code image and the push sections."""
import base64
import re
import unittest
from unittest.mock import MagicMock, patch

import bot

URL = "https://ntfy.example"
INVITE = "https://i.delta.chat/#ABC&v=3&n=Ntfy+Bot"
SECRET = "very-secret-token"


def page(public_url=URL, qrdata=INVITE, up=False, sunup=False, up_token=None, auth_token=None):
    with patch.object(bot, "UNIFIEDPUSH_ENABLED", up), patch.object(bot, "ap_server", MagicMock() if sunup else None), \
         patch.object(bot, "UP_TOKEN", up_token), patch.object(bot, "AUTH_TOKEN", auth_token):
        return bot._index_page(public_url, qrdata)


class TestHomePage(unittest.TestCase):
    def test_purpose_comes_first_and_push_is_absent_when_off(self):
        html = page()
        self.assertLess(html.index("Send notifications from your scripts"), html.index("Quick start"))
        self.assertNotIn("Push notifications", html)
        self.assertNotIn("Sunup", html)
        self.assertIn(f'curl -d "Hello from ntfy" {URL}/test', html)

    def test_qr_code_is_an_image_behind_a_click(self):
        html = page()
        self.assertIn(f'<a href="{INVITE.replace("&", "&amp;")}">Add this bot</a>', html)
        hidden = re.search(r"<details>.*?</details>", html, re.S).group(0)
        self.assertNotIn("<details open", html)
        data = re.search(r'src="data:image/svg\+xml;base64,([^"]+)"', hidden).group(1)
        self.assertIn(b"<svg", base64.b64decode(data))

    def test_no_bot_block_without_an_invite_link(self):
        html = page(qrdata=None)
        self.assertNotIn("Add this bot", html)
        self.assertNotIn("<details", html)

    def test_each_push_server_only_when_on(self):
        ntfy, sunup = page(up=True), page(sunup=True)
        self.assertIn("With the ntfy app", ntfy)
        self.assertNotIn("Sunup", ntfy)
        self.assertIn("With Sunup", sunup)
        self.assertNotIn("With the ntfy app", sunup)
        self.assertIn("moves all apps", sunup)
        self.assertIn(f"<code>{URL}</code>", sunup)
        self.assertNotIn("token", ntfy + sunup)

    def test_no_push_without_a_public_address(self):
        self.assertNotIn("Push notifications", page(public_url=None, up=True, sunup=True))

    def test_tokens_are_mentioned_and_never_shown(self):
        html = page(up=True, sunup=True, up_token=SECRET, auth_token=SECRET + "-publish")
        self.assertNotIn(SECRET, html)
        self.assertIn(f"{URL}/?auth=&lt;token&gt;", html)
        self.assertIn("token as the password", html)
        self.assertIn("needs a token to publish", html)

    def test_configured_values_are_escaped(self):
        html = page('https://x.example/"><i>', 'x"><script>', up=True, sunup=True)
        self.assertNotIn('"><i>', html)
        self.assertNotIn('x"><script>', html)

    def test_both_languages_with_a_switch_and_the_source_link(self):
        for html in (page(), page(up=True, sunup=True, up_token=SECRET, auth_token=SECRET)):
            self.assertEqual(html.count('<span class="en">'), html.count('<span class="ru" lang="ru">'))
            for english, russian in re.findall(r'<span class="en">(.*?)</span><span class="ru" lang="ru">(.*?)</span>',
                                               html, re.S):
                self.assertRegex(russian, "[а-яё]", english)
                self.assertNotRegex(english, "[а-яё]")
        self.assertIn('data-set="en"', html)
        self.assertIn('data-set="ru"', html)
        self.assertIn('localStorage.getItem("lang")', html)
        self.assertIn('/^ru\\b/i.test(navigator.language', html)
        self.assertIn('html[data-l="en"] .ru', html)
        self.assertIn('<a href="https://github.com/mrgluek/deltachat_ntfy">', html)
        self.assertIn("</a> · MIT</span>", html)
        self.assertNotIn(SECRET, html)


class TestHomePageCache(unittest.IsolatedAsyncioTestCase):
    async def test_the_page_and_its_qr_code_are_built_once(self):
        rpc = MagicMock()
        rpc.get_all_account_ids.return_value = [1]
        rpc.get_config.return_value = "1"
        rpc.get_chat_securejoin_qr_code.return_value = INVITE
        request = MagicMock()
        request.headers = {}
        bot.clear_index_cache()
        self.addCleanup(bot.clear_index_cache)
        with patch.object(bot, "dc_bot_instance", MagicMock(rpc=rpc)), patch.dict(bot.bot_qr_cache, clear=True), \
             patch.object(bot, "check_rate_limit", return_value=True), \
             patch.object(bot.database, "get_config", return_value=URL) as get_config, \
             patch.object(bot, "_qr_image", wraps=bot._qr_image) as image:
            first = await bot.handle_index(request)
            for _ in range(200):
                await bot.handle_index(request)
        self.assertIn("data:image/svg+xml", first.text)
        self.assertEqual((image.call_count, get_config.call_count, rpc.get_all_account_ids.call_count), (1, 1, 1))


if __name__ == "__main__":
    unittest.main()
