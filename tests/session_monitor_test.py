import asyncio
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import proxy_positions
from scripts import wb_session_monitor as monitor


class SessionMonitorTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        p = patch.object(monitor.config, "DATA_DIR", temporary.name)
        p.start(); self.addCleanup(p.stop)

    def test_search_498_logs_only_recognized_signals_and_keeps_server_delay(self):
        response = SimpleNamespace(status_code=498, headers={"Retry-After": "120", "Set-Cookie": "private-cookie"},
                                   content="Подозрительная активность. Новая попытка через 01:23. private-body".encode())
        with patch.object(proxy_positions.curl_requests, "get", return_value=response) as request, \
                patch.object(proxy_positions.wb_search_audit, "record"), \
                self.assertLogs(proxy_positions.logger, "WARNING") as logs:
            _, error = proxy_positions._search_unpaced_sync({}, {})
        request.assert_called_once()
        self.assertEqual((error["error_state"], error["status_code"], error["retry_after"]), ("antibot", 498, 120))
        self.assertIn("signals=suspicious_activity page_wait=83", logs.output[0])
        self.assertNotIn("private-", str(logs.output))

    def test_search_498_distinguishes_challenge_from_storefront_reference(self):
        for path, label in (("/challenges/antibot/", "wb_challenge"), ("/antibot/", "antibot_reference")):
            response = SimpleNamespace(content=f'<html><script src="{path}private"></script>'.encode())
            with self.assertLogs(proxy_positions.logger, "WARNING") as logs:
                proxy_positions._log_search_498(response)
            self.assertIn(f"signals={label} page_wait=None format=html", logs.output[0])
            self.assertNotIn("private", logs.output[0])

    def _login_window(self, phone_visible, token_ready, action_ready=lambda t: False):
        clock = [0]
        page = Mock()
        page.url = "https://www.wildberries.ru/"
        page.evaluate.return_value = {}
        page.wait_for_timeout.side_effect = lambda ms: clock.__setitem__(0, clock[0] + ms / 1000)
        page.locator.return_value.first.is_visible.side_effect = lambda: phone_visible(clock[0])
        context = Mock()
        context.cookies.return_value = []
        bot = Mock()
        bot._wb_context_has_auth_tokens.side_effect = lambda *a: (token_ready(clock[0]), {})
        button = Mock()
        bot._wb_saved_login_action.side_effect = lambda *a, **kw: ("account", button) if action_ready(clock[0]) and not kw["account_selected"] else None
        save = Mock()
        with patch.object(monitor.time, "monotonic", side_effect=lambda: clock[0]), \
                patch.object(monitor.positions, "_wb_session", {}), patch.object(monitor.positions, "_token_cache", {}), \
                patch.object(monitor, "probe", return_value={"state": "healthy", "status": 200}) as probe, \
                patch.object(monitor, "atomic_json"):
            result = monitor._resume_context(context, page, bot, save, Path("unused"))
        return result, save, probe, clock[0]

    def test_phone_form_before_account_chooser_does_not_abort_login(self):
        result, save, probe, elapsed = self._login_window(lambda t: t < 12, lambda t: t >= 16, lambda t: t >= 12)
        self.assertEqual(result["state"], "refreshed")
        self.assertEqual(elapsed, 16)
        save.assert_called_once()
        probe.assert_called_once_with(reload=False)

    def test_stable_phone_form_observes_entire_window_without_saving(self):
        result, save, probe, elapsed = self._login_window(lambda t: True, lambda t: False)
        self.assertEqual(result["state"], "login_required")
        self.assertGreaterEqual(elapsed, 75)
        self.assertGreaterEqual(result["diagnostics"]["phone_stable_seconds"], 75)
        save.assert_not_called()
        probe.assert_not_called()

    def test_phone_form_at_end_of_window_is_not_confirmed_login_requirement(self):
        result, save, probe, _ = self._login_window(lambda t: t >= 70, lambda t: False)
        self.assertEqual(result["state"], "refresh_blocked")
        self.assertLess(result["diagnostics"]["phone_stable_seconds"], 20)
        save.assert_not_called()

    def test_html_challenge_with_200_is_not_success(self):
        response = SimpleNamespace(status_code=200, headers={}, text="Подозрительная активность")
        with patch.object(monitor.positions.curl_requests, "get", return_value=response), patch.object(monitor.positions, "_build_headers", return_value={}):
            self.assertEqual(monitor.probe(reload=False)["state"], "antibot")

    def test_empty_catalog_is_not_success(self):
        response = SimpleNamespace(status_code=200, headers={}, text="{}", json=lambda: {"products": []})
        with patch.object(monitor.positions.curl_requests, "get", return_value=response), patch.object(monitor.positions, "_build_headers", return_value={}):
            self.assertEqual(monitor.probe(reload=False)["state"], "invalid_response")

    def test_retry_after_is_respected_and_backoff_is_capped(self):
        self.assertEqual(monitor.delay_for({"state": "rate_limited", "retry_after": 1800}, 1, 300), 1800)
        self.assertEqual(monitor.delay_for({"state": "antibot"}, 1, 300), 900)
        self.assertEqual(monitor.delay_for({"state": "antibot"}, 1000, 300), 7200)

    def test_session_metadata_does_not_contain_credentials(self):
        secret = "private-token"
        data = {"saved_at": 1, "localStorage": {"wbx__tokenData": json.dumps({"token": secret, "phone": secret})}, "cookies": {"x_wbaas_token": secret}}
        with patch.object(monitor, "read_json", return_value=data):
            self.assertNotIn(secret, json.dumps(monitor.session_metadata()))

    def _cycle(self, initial, result, refresh=None):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        directory = Path(temporary.name)
        state = {"start_at": 100, "end_at": 1000, "interval": 300, "next_at": 100,
                 "failures": 1, "recover_pending": True, **initial}
        monitor.atomic_json(directory / "state.json", state)
        results = iter(result if isinstance(result, list) else [result])
        def complete_probe(**kwargs):
            # The current iteration runs; its next loop finishes the experiment.
            state_time[0] = 500
            return next(results)
        state_time = [200]
        real_write = monitor.atomic_json
        def finish_iteration(path, data):
            real_write(path, data)
            state_time[0] = 1001
        with patch.object(monitor.time, "time", side_effect=lambda: state_time[0]), patch.object(monitor, "probe", side_effect=complete_probe), patch.object(monitor, "session_metadata", return_value={}), patch.object(monitor, "production_load", return_value={}), patch.object(monitor, "refresh_subprocess", return_value=refresh) as renew, patch.object(monitor, "atomic_json", side_effect=finish_iteration), patch.object(monitor.config, "DATA_DIR", str(directory)), patch.object(monitor, "report"):
            monitor.run(directory, 12, 300)
        return renew, monitor.read_json(directory / "state.json")

    def test_natural_recovery_does_not_renew_session(self):
        renew, state = self._cycle({}, {"state": "healthy"})
        renew.assert_not_called()
        self.assertFalse(state["recover_pending"])

    def test_sms_requirement_backs_off_six_hours(self):
        renew, state = self._cycle({}, {"state": "antibot"}, {"state": "login_required"})
        renew.assert_called_once_with()
        self.assertEqual(state["next_at"], 500 + 21600)

    def test_first_antibot_failure_waits_before_refresh(self):
        renew, state = self._cycle({"recover_pending": False, "failures": 0}, {"state": "antibot"})
        renew.assert_not_called()
        self.assertEqual(state["next_at"], 1400)

    def test_successful_refresh_requires_successful_recheck(self):
        renew, state = self._cycle({}, [{"state": "antibot"}, {"state": "healthy"}], {"state": "refreshed"})
        renew.assert_called_once_with()
        self.assertEqual(state["failures"], 0)
        self.assertFalse(state["recover_pending"])

    def test_rejected_recheck_preserves_failure_backoff(self):
        _, state = self._cycle({}, [{"state": "antibot"}, {"state": "antibot"}], {"state": "refreshed"})
        self.assertEqual(state["failures"], 2)
        self.assertTrue(state["recover_pending"])
        self.assertEqual(state["next_at"], 2300)

    def test_fast_recovery_policy_renews_once_and_verifies(self):
        renew, state = self._cycle({"recover_pending": False, "failures": 0, "immediate_refresh": True}, [{"state": "antibot"}, {"state": "healthy"}], {"state": "refreshed"})
        renew.assert_called_once_with()
        self.assertEqual(state["failures"], 0)
        self.assertEqual(state["next_at"], 800)

    def test_retry_after_prevents_fast_recovery_even_when_already_pending(self):
        renew, state = self._cycle({"immediate_refresh": True, "failures": 0}, {"state": "antibot", "retry_after": 2400})
        renew.assert_not_called()
        self.assertEqual(state["next_at"], 2900)

    def test_existing_auth_cache_is_reloaded_at_batch_boundary(self):
        with patch.object(proxy_positions, "_wb_session", {"saved_at": 1}), patch.object(proxy_positions, "_token_cache", {"__direct__": {}}), patch.object(proxy_positions, "_load_wb_session") as session, patch.object(proxy_positions, "_load_token_cache") as cookies, patch.object(proxy_positions.curl_requests, "Session"), patch.object(proxy_positions.config, "WB_PROXIES", []):
            asyncio.run(proxy_positions.get_positions(1, []))
        session.assert_called_once_with()
        cookies.assert_called_once_with()

    def test_full_probe_checks_all_four_pages_and_extracts_positions(self):
        secret = "private-response-cookie"
        response = SimpleNamespace(status_code=200, json=lambda: {"products": [{"id": 123}]}, text=secret, cookies={"x_wbaas_token": secret}, headers={"Set-Cookie": secret})
        with patch.object(monitor.positions.curl_requests, "Session") as session, patch.object(monitor.positions, "_build_headers", return_value={}):
            client = session.return_value.__enter__.return_value
            client.get.return_value = response
            result = monitor.full_probe(123)
        self.assertEqual(result["state"], "healthy")
        self.assertIsNotNone(result["promo_pos"])
        self.assertIsNotNone(result["organic_pos"])
        self.assertNotIn(secret, json.dumps(result))
        self.assertEqual(result["responses"][0]["cookie_names_received"], ["x_wbaas_token"])
        self.assertEqual([(r["page"], r["variant"]) for r in result["responses"]],
                         [("1", "normal"), ("2", "normal"), ("1", "no_promo"), ("2", "no_promo")])

    def test_full_probe_stops_at_first_rejection(self):
        response = SimpleNamespace(status_code=498, json=lambda: {})
        with patch.object(monitor.positions.curl_requests, "Session") as session, patch.object(monitor.positions, "_build_headers", return_value={}):
            client = session.return_value.__enter__.return_value
            client.get.return_value = response
            result = monitor.full_probe(123)
        self.assertEqual(result["state"], "antibot")
        self.assertEqual(result["status"], 498)
        client.get.assert_called_once()


if __name__ == "__main__":
    unittest.main()
