"""Protect the destructive action in the disposable backend-death checker."""

import unittest
from unittest import mock

import queued_failover_check


class KillGuardTests(unittest.TestCase):
    def test_refuses_other_projects_gpu_services_and_automatic_restarts(self):
        for project, service, restart in [
            ("learning", "backend-cpu", "no"),
            ("check", "backend-gpu", "no"),
            ("check", "backend-cpu", "unless-stopped"),
        ]:
            info = {"Config": {"Labels": {"com.docker.compose.project": project,
                                           "com.docker.compose.service": service}},
                    "HostConfig": {"RestartPolicy": {"Name": restart}}}
            with (
                self.subTest(project=project, service=service, restart=restart),
                mock.patch.object(queued_failover_check, "inspect", return_value=info),
                mock.patch.object(queued_failover_check, "command") as command,
                self.assertRaisesRegex(RuntimeError, "Refusing to kill"),
            ):
                queued_failover_check.kill_cpu("container", "check")
            command.assert_not_called()

    def test_kills_only_the_validated_cpu_and_records_exit_code(self):
        info = {"Config": {"Labels": {"com.docker.compose.project": "check",
                                       "com.docker.compose.service": "backend-cpu"}},
                "HostConfig": {"RestartPolicy": {"Name": "no"}}}
        with (
            mock.patch.object(queued_failover_check, "inspect",
                              side_effect=[info, {"State": {"ExitCode": 137}}]),
            mock.patch.object(queued_failover_check, "command") as command,
        ):
            self.assertEqual(queued_failover_check.kill_cpu("cpu-container", "check"), 137)
        command.assert_called_once_with(["docker", "kill", "--signal", "KILL", "cpu-container"])


if __name__ == "__main__":
    unittest.main()
