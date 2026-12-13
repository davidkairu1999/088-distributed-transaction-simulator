"""Run one explicit local saga service; no automatic remote or cloud operations."""

import argparse
import json
import os
import socket

from .models import Configuration, SagaError


def validate_listener(fd, port):
    duplicate = None
    try:
        if fd < 3:
            raise SagaError("invalid_listener", 422)
        duplicate = os.dup(fd)
        with socket.socket(fileno=duplicate) as listener:
            duplicate = None
            if (
                listener.family != socket.AF_INET
                or listener.getsockopt(socket.SOL_SOCKET, socket.SO_TYPE) != socket.SOCK_STREAM
                or listener.getsockname() != ("127.0.0.1", port)
            ):
                raise SagaError("invalid_listener", 422)
            listener.listen(32)
    except (OSError, ValueError, TypeError) as error:
        raise SagaError("invalid_listener", 422) from error
    finally:
        if duplicate is not None:
            os.close(duplicate)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=("inventory", "fulfillment", "orchestrator"))
    parser.add_argument("--database", required=True)
    parser.add_argument(
        "--initialize", action="store_true", help="Create a fresh owned database and exit"
    )
    for role in ("inventory", "fulfillment", "orchestrator"):
        parser.add_argument("--" + role + "-port", type=int, required=True)
    parser.add_argument("--fd", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--delay-step", help=argparse.SUPPRESS)
    parser.add_argument("--fail-once-step", help=argparse.SUPPRESS)
    parser.add_argument("--unavailable-step", help=argparse.SUPPRESS)
    parser.add_argument("--pause-saga", help=argparse.SUPPRESS)
    parser.add_argument("--pause-fd", type=int, help=argparse.SUPPRESS)
    args = parser.parse_args()
    try:
        configuration = Configuration(
            args.inventory_port, args.fulfillment_port, args.orchestrator_port
        )
        if args.initialize:
            if any(
                value is not None
                for value in (
                    args.fd,
                    args.delay_step,
                    args.fail_once_step,
                    args.unavailable_step,
                    args.pause_saga,
                    args.pause_fd,
                )
            ):
                raise SagaError("initialization_has_no_runtime_faults", 422)
            from .orchestrator import Orchestrator
            from .participant import Participant

            store = (
                Orchestrator(args.database, initialize=True)
                if args.role == "orchestrator"
                else Participant(args.database, args.role, initialize=True)
            )
            store.close()
            print(json.dumps({"status": "initialized", "role": args.role}))
            return
        port = getattr(configuration, args.role + "_port")
        if args.fd is not None:
            validate_listener(args.fd, port)
        import uvicorn

        from .api import orchestrator_app, participant_app

        if args.role == "orchestrator":
            if any((args.delay_step, args.fail_once_step, args.unavailable_step)):
                raise SagaError("invalid_fault_role", 422)
            app = orchestrator_app(
                args.database, configuration, pause_saga=args.pause_saga, pause_fd=args.pause_fd
            )
        else:
            if args.pause_saga is not None or args.pause_fd is not None:
                raise SagaError("invalid_fault_role", 422)
            app = participant_app(
                args.database,
                args.role,
                delay_step=args.delay_step,
                fail_once_step=args.fail_once_step,
                unavailable_step=args.unavailable_step,
            )
        uvicorn.run(
            app,
            host="127.0.0.1",
            port=port,
            fd=args.fd,
            loop="asyncio",
            http="h11",
            ws="none",
            workers=1,
            access_log=False,
            log_level="warning",
            timeout_graceful_shutdown=3,
            limit_concurrency=16,
            timeout_keep_alive=1,
            backlog=32,
        )
    except SagaError as error:
        parser.exit(1, json.dumps({"status": "FAIL", "error": error.code}) + "\n")


if __name__ == "__main__":
    main()
