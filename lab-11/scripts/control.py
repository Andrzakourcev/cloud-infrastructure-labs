"""Операции с ролями PostgreSQL в отдельном Compose-проекте ЛР11."""
import argparse
import fcntl
import json
import os
import subprocess
from pathlib import Path
from time import monotonic, sleep


LAB = Path(__file__).resolve().parents[1]
STATE = LAB / "container-data"
NODES = {"db-a", "db-b", "db-dr"}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def wait_for(check, description, timeout=30):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        try:
            answer = check()
            if answer:
                return answer
        except (OSError, subprocess.SubprocessError):
            pass
        sleep(0.35)
    raise RuntimeError(f"Не дождались: {description}")


class Lab:
    def __init__(self, sudo=False):
        self.command = (["sudo", "-n"] if sudo else []) + [
            "docker", "compose", "--project-name", "techshop-lab11", "--project-directory", str(LAB),
            "-f", str(LAB / "docker-compose.yml"),
        ]

    def compose(self, *args, timeout=120):
        result = subprocess.run([*self.command, *args], cwd=LAB, check=False,
                                capture_output=True, text=True, timeout=timeout)
        if result.returncode:
            raise RuntimeError(f"Compose {' '.join(args[:3])}: {result.stderr.strip()[-1200:]}")
        return result.stdout.strip()

    def running(self, service):
        return bool(self.compose("ps", "--status", "running", "-q", service))

    def sql(self, node, query):
        return self.compose("exec", "-T", "-u", "postgres", node,
                            "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-d", "techshop", "-c", query, timeout=30)

    def postgres_ready(self, node, recovery=None):
        def check():
            try:
                result = self.sql(node, "SELECT pg_is_in_recovery()")
                return result in {"t", "f"} if recovery is None else result == ("t" if recovery else "f")
            except RuntimeError:
                return False
        return check

    def writer(self):
        node = (STATE / "writer").read_text().strip()
        require(node in (NODES | {"none"}), "Неизвестный владелец роли записи")
        return node

    def select_writer(self, node):
        require(node in (NODES | {"none"}), "Неизвестный владелец роли записи")
        temp = STATE / f".writer-{os.getpid()}"
        temp.write_text(node + "\n")
        temp.chmod(0o644)
        temp.replace(STATE / "writer")

    def sole_writer(self, node):
        writable = [candidate for candidate in sorted(NODES)
                    if self.running(candidate) and self.postgres_ready(candidate, False)()]
        require(writable == [node], f"Ожидался один writable узел {node}, получено {writable}")

    def promote(self, previous, candidate):
        require(candidate in NODES and previous in NODES and candidate != previous, "Проверьте имена узлов")
        require(self.writer() in {previous, candidate, "none"}, "Не совпала роль прежнего primary")
        require(not self.running(previous), f"Остановите прежний primary {previous}")
        for node in NODES - {candidate, previous}:
            require(not self.running(node) or self.postgres_ready(node, True)(),
                    f"Узел {node} работает, но его роль реплики не подтверждена")
        # Сначала запрещаем запись у всех API и на старте PostgreSQL, затем меняем роль.
        self.select_writer("none")
        if self.postgres_ready(candidate, True)():
            # Реплика должна применить WAL, который успела получить от остановленного источника.
            def caught_up():
                return self.sql(candidate, """SELECT pg_last_wal_receive_lsn() IS NOT NULL
                  AND pg_last_wal_replay_lsn() >= pg_last_wal_receive_lsn()""") == "t"

            wait_for(caught_up, "реплика применила полученный WAL")
            require(not self.running(previous), f"{previous} запустился во время проверки")
            require(self.sql(candidate, "SELECT pg_promote(wait_seconds => 20)") == "t",
                    "Не удалось повысить реплику")
        self.sole_writer(candidate)
        self.select_writer(candidate)
        return candidate

    def rejoin(self, node):
        writer = self.writer()
        require(writer in NODES and node in NODES - {writer}, "Выберите остановленный узел, отличный от primary")
        self.sole_writer(writer)
        require(not self.running(node), f"Остановите {node} перед созданием новой копии")
        self.compose("run", "--rm", "-T", "--no-deps", "--entrypoint", "sh", node, "/dr/postgres/rejoin.sh")
        self.compose("start", node)
        wait_for(self.postgres_ready(node, True), f"{node} доступен как readonly")
        self.wait_replica(writer, node)

    def wait_replica(self, writer, node, sync_state=None):
        require(writer in NODES and node in NODES, "Неизвестный узел PostgreSQL")
        condition = "" if sync_state is None else " AND sync_state = 'sync'"

        def check():
            return self.sql(writer, f"""SELECT EXISTS (SELECT 1 FROM pg_stat_replication
                WHERE application_name = '{node}' AND state = 'streaming'{condition})""") == "t"

        wait_for(check, f"{node} получает WAL от {writer}")

    def set_sync(self, writer, standby=None):
        self.sole_writer(writer)
        if standby is not None:
            require(standby in NODES - {writer}, "Неизвестный узел standby")
            self.wait_replica(writer, standby)
            self.sql(writer, f"""ALTER SYSTEM SET synchronous_standby_names TO 'FIRST 1 ("{standby}")'""")
        else:
            self.sql(writer, "ALTER SYSTEM RESET synchronous_standby_names")
        self.sql(writer, "SELECT pg_reload_conf()")
        if standby is not None:
            self.wait_replica(writer, standby, "sync")
        else:
            wait_for(lambda: self.sql(writer, "SHOW synchronous_standby_names") == "",
                     "primary применил временный асинхронный режим")

    def degrade(self, failed_standby):
        writer = self.writer()
        require(writer in NODES - {failed_standby}, "Выберите реплику")
        require(not self.running(failed_standby), "Реплика ещё запущена")
        setting = self.sql(writer, "SHOW synchronous_standby_names")
        require(setting == f'FIRST 1 ("{failed_standby}")', "Эта реплика не является sync-кандидатом")
        remaining = (NODES - {writer, failed_standby}).pop()
        self.wait_replica(writer, remaining)
        self.set_sync(writer)

    def planned_handoff(self, candidate):
        writer = self.writer()
        self.sole_writer(writer)
        self.wait_replica(writer, candidate)
        self.select_writer("none")
        # Закрываем вход в приложения пишущего региона и даём текущим запросам завершиться.
        applications = ("app-dr",) if writer == "db-dr" else ("app-a", "app-b")
        self.compose("stop", "-t", "10", *applications)

        def db_drained():
            return self.sql(writer, """SELECT count(*) = 0 FROM pg_stat_activity
                WHERE usename = 'techshop_app' AND xact_start IS NOT NULL""") == "t"

        wait_for(db_drained, "завершены транзакции приложений")
        lsn = self.sql(writer, "SELECT pg_current_wal_lsn()")
        wait_for(lambda: self.sql(candidate, f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn") == "t",
                 "кандидат догнал primary")
        self.compose("stop", "-t", "6", writer)
        self.promote(writer, candidate)
        self.compose("start", *applications)


def locked():
    lock = (STATE / "operation.lock").open("a")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        lock.close()
        raise RuntimeError("Уже выполняется операция ЛР11") from None
    return lock


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sudo-docker", action="store_true")
    sub = parser.add_subparsers(dest="action", required=True)
    promote = sub.add_parser("promote")
    promote.add_argument("previous", choices=sorted(NODES))
    promote.add_argument("candidate", choices=sorted(NODES))
    rejoin = sub.add_parser("rejoin")
    rejoin.add_argument("node", choices=sorted(NODES))
    sync = sub.add_parser("sync")
    sync.add_argument("standby", choices=sorted(NODES))
    drop_sync = sub.add_parser("degrade")
    drop_sync.add_argument("failed_standby", choices=sorted(NODES))
    handoff = sub.add_parser("handoff")
    handoff.add_argument("candidate", choices=sorted(NODES))
    args = parser.parse_args()
    lab = Lab(args.sudo_docker)
    try:
        with locked():
            if args.action == "promote":
                lab.promote(args.previous, args.candidate)
            elif args.action == "rejoin":
                lab.rejoin(args.node)
            elif args.action == "sync":
                lab.set_sync(lab.writer(), args.standby)
            elif args.action == "degrade":
                lab.degrade(args.failed_standby)
            else:
                lab.planned_handoff(args.candidate)
        print(json.dumps({"writer": lab.writer(), "action": args.action}))
    except (RuntimeError, OSError, subprocess.SubprocessError) as error:
        raise SystemExit(str(error))


if __name__ == "__main__":
    main()
