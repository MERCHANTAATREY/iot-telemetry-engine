import json
import logging
import time
from typing import Any, Dict

import docker
from docker.errors import APIError, ImageNotFound

logger = logging.getLogger("sandbox-engine")

SANDBOX_IMAGE = "python:3.11-slim"


class DockerSandboxRunner:
    def __init__(self, image: str = SANDBOX_IMAGE, timeout_sec: int = 5):
        self.image = image
        self.timeout_sec = timeout_sec
        self.client = docker.from_env()

    def ensure_image(self) -> None:
        """Pulls the lightweight runtime image once if not already cached locally."""
        try:
            self.client.images.get(self.image)
            logger.info("Sandbox image '%s' found in local cache.", self.image)
        except ImageNotFound:
            logger.info("Pulling sandbox image '%s'...", self.image)
            self.client.images.pull(self.image)
            logger.info("Sandbox image '%s' pulled successfully.", self.image)

    def execute_rule(self, readings: Dict[str, Any], rule_script: str) -> Dict[str, Any]:
        """
        Executes a dynamic telemetry validation script inside an ephemeral,
        offline, resource-capped Docker container with a strict timeout.
        """
        readings_json = json.dumps(readings)
        wrapped_code = (
            "import json\n"
            f"readings = json.loads({repr(readings_json)})\n"
            f"{rule_script}\n"
            "print('VALIDATION_PASSED')\n"
        )

        container = None
        start_time = time.perf_counter()

        try:
            container = self.client.containers.run(
                image=self.image,
                command=["python", "-c", wrapped_code],
                detach=True,
                network_mode="none",
                mem_limit="64m",
                memswap_limit="64m",
                nano_cpus=250_000_000,
                pids_limit=32,
                read_only=True,
                cap_drop=["ALL"],
                user="65534:65534",
                security_opt=["no-new-privileges"],
            )

            exit_status = container.wait(timeout=self.timeout_sec)
            duration_ms = round((time.perf_counter() - start_time) * 1000, 2)
            logs = container.logs(stdout=True, stderr=True).decode("utf-8", errors="replace").strip()
            status_code = exit_status.get("StatusCode", 1)

            if status_code == 0:
                return {
                    "status": "validated",
                    "execution_ms": duration_ms,
                    "output": logs,
                }

            return {
                "status": "rejected",
                "execution_ms": duration_ms,
                "reason": f"Validation rule failed (exit_code={status_code})",
                "error_detail": logs,
            }

        except Exception as exc:
            duration_ms = round((time.perf_counter() - start_time) * 1000, 2)
            err_msg = str(exc)
            is_timeout = "Read timed out" in err_msg or "timed out" in err_msg.lower()
            return {
                "status": "timeout" if is_timeout else "sandbox_error",
                "execution_ms": duration_ms,
                "reason": f"Execution exceeded {self.timeout_sec}s limit" if is_timeout else "Sandbox runtime failure",
                "error_detail": err_msg,
            }
        finally:
            if container is not None:
                try:
                    container.remove(force=True)
                except APIError:
                    pass
