"""MT5 broker PnL reporting. Backend business logic and regression checks.
Dependencies: pandas, MT5Manager, openpyxl.
Run checks: python -m unittest reporting_core.BusinessLogicTests.
Historical snapshots are end-of-day UTC. Movements come ONLY from deals.
Saved credentials use the reference config/managers.json format.
"""
import io
import fnmatch
import hashlib
import json
import math
import re
import sys
import unittest
from collections import defaultdict
from datetime import datetime, time, timedelta, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile

import pandas as pd

try:
    import MT5Manager
    MT5_IMPORT_ERROR = None
except (ImportError, OSError) as exc:
    MT5Manager = None
    MT5_IMPORT_ERROR = str(exc)

from paths import CONFIG
MANAGER_STORE = CONFIG / "managers.json"
REPORT_VERSION = 8
TRANSACTION_RULES_STORE = CONFIG / "transaction_rules.json"


def load_transaction_rules():
    """Explicit, ticket-specific reviewed allocations; never infer corrections."""
    if not TRANSACTION_RULES_STORE.exists():
        return []
    rules = json.loads(TRANSACTION_RULES_STORE.read_text(encoding="utf-8-sig"))
    if not isinstance(rules, list):
        raise ValueError("transaction_rules.json must contain a list of reviewed rules.")
    if any(not isinstance(rule, dict) for rule in rules):
        raise ValueError("Each reviewed transaction rule must be an object.")
    return rules

def _last_error_text():
    try:
        err = MT5Manager.LastError()
    except Exception as exc:
        return str(exc)

    if isinstance(err, tuple):
        native_code = err[0] if len(err) > 0 else ""
        retcode = err[1] if len(err) > 1 else ""
        message = err[2] if len(err) > 2 else ""
        if message:
            return f"{message} (native={native_code}, retcode={retcode})"
        return f"native={native_code}, retcode={retcode}"
    return str(err)

def _retcode_to_int(code):
    try:
        return int(code)
    except Exception:
        try:
            return int(getattr(code, "value"))
        except Exception:
            return None

def _value(obj, *names, default=None):
    if obj is None:
        return default

    if isinstance(obj, dict):
        for name in names:
            snake = re.sub(r"(?<!^)(?=[A-Z])", "_", str(name)).lower()
            for key in (name, str(name).lower(), str(name).upper(), snake):
                if key in obj:
                    return obj.get(key, default)

    if hasattr(obj, "_asdict"):
        try:
            data = obj._asdict()
            if isinstance(data, dict):
                for name in names:
                    snake = re.sub(r"(?<!^)(?=[A-Z])", "_", str(name)).lower()
                    for key in (name, str(name).lower(), str(name).upper(), snake):
                        if key in data:
                            return data.get(key, default)
        except Exception:
            pass

    checked = set()
    for name in names:
        for candidate in (
            name,
            str(name).lower(),
            str(name).upper(),
            str(name)[:1].lower() + str(name)[1:],
            re.sub(r"(?<!^)(?=[A-Z])", "_", str(name)).lower(),
        ):
            if candidate in checked:
                continue
            checked.add(candidate)
            try:
                attr = getattr(obj, candidate)
            except Exception:
                continue
            try:
                return attr() if callable(attr) else attr
            except Exception:
                continue

    return default

def _to_int(value, default=None):
    try:
        if value is None:
            return default
        return int(value)
    except Exception:
        return default

def _enum_int(default, *path):
    obj = MT5Manager
    try:
        for part in path:
            obj = getattr(obj, part)
        return int(obj)
    except Exception:
        return int(default)

def _date_bounds_utc(day):
    start_dt = datetime.combine(day, time.min, tzinfo=timezone.utc)
    end_dt = datetime.combine(day, time.max, tzinfo=timezone.utc)
    return int(start_dt.timestamp()), int(end_dt.timestamp())


def _to_float(value, default=None):
    try:
        number = float(value)
        return number if math.isfinite(number) else default
    except (TypeError, ValueError, OverflowError):
        return default


def _pick_float(*values, default=None):
    for value in values:
        number = _to_float(value)
        if number is not None:
            return number
    return default


def _is_retcode_like(value):
    return isinstance(value, int) and not isinstance(value, bool) or "EnMTAPIRetcode" in type(value).__name__


def _unwrap_response(resp):
    """Preserve tuple compatibility and support envelope objects/dictionaries."""
    if isinstance(resp, tuple):
        if len(resp) >= 2 and isinstance(resp[0], bool):
            return (0 if resp[0] else -1), resp[1], str(resp[2]) if len(resp) > 2 else ""
        if len(resp) >= 2 and _is_retcode_like(resp[0]):
            return _retcode_to_int(resp[0]), resp[1], str(resp[2]) if len(resp) > 2 else ""
        if len(resp) == 1:
            return None, resp[0], ""
    code = _value(resp, "retcode", "RetCode", default=None)
    if code is not None:
        return _retcode_to_int(code), _value(resp, "data", "Data"), str(_value(resp, "message", "Message", default=""))
    return None, resp, ""


def _as_list(value):
    if value is None:
        return []
    if isinstance(value, (list, tuple)):
        return list(value)
    if isinstance(value, dict):
        # A record dictionary is a single record, not an empty array.
        return [value]
    if isinstance(value, (str, bytes, bool, int, float)):
        return []
    try:
        return list(value)
    except TypeError:
        pass
    total = _value(value, "Total", "Count", default=None)
    getter = getattr(value, "Next", None) or getattr(value, "Get", None)
    if total is not None and getter is not None:
        return [getter(i) for i in range(int(total))]
    return [value]


def _last_error_code():
    try:
        error = MT5Manager.LastError()
        if isinstance(error, tuple):
            return _retcode_to_int(error[1]) if len(error) > 1 else None
        return _retcode_to_int(_value(error, "RetCode", "Code"))
    except Exception:
        return None


def _response_to_data(resp, ctx, allow_empty=False):
    code, data, message = _unwrap_response(resp)
    # This wrapper returns False + MT_RET_ERR_NOTFOUND for empty history,
    # including groups with accounts but no deals. It is not a request failure.
    empty_codes = {1, 13}
    if allow_empty and (code in empty_codes or
                        (code is None and (data is None or data is False) and _last_error_code() in empty_codes)):
        return [], None
    # MT_RET_OK_NONE is an explicitly empty successful request.
    if code == _enum_int(1, "EnMTAPIRetcode", "MT_RET_OK_NONE") and data is None:
        return [], None
    if code is not None and code != 0:
        return None, f"{ctx} failed ({code}): {message or _last_error_text()}"
    if data is None or data is False:
        return None, f"{ctx} failed: {_last_error_text()}"
    if _is_retcode_like(data):
        value = _retcode_to_int(data)
        if value == 1 or (allow_empty and value == 13):
            return [], None
        return None, f"{ctx} returned status {value} without data: {_last_error_text()}"
    if data is True:
        return None, f"{ctx} returned success without data."
    return data, None


def _call_succeeded(resp):
    if isinstance(resp, bool):
        return resp
    code, data, _ = _unwrap_response(resp)
    if code is not None:
        return code == 0
    if _is_retcode_like(data):
        return _retcode_to_int(data) == 0
    return False


def load_managers():
    if not MANAGER_STORE.exists():
        return {}, None
    try:
        raw = json.loads(MANAGER_STORE.read_text(encoding="utf-8-sig"))
        if not isinstance(raw, dict):
            raise ValueError("Expected a mapping of manager names to credentials.")
        result = {}
        for name, cfg in raw.items():
            if not isinstance(cfg, dict) or not isinstance(name, str):
                raise ValueError("Invalid manager entry.")
            result[name] = {"server": str(cfg.get("server", "")).strip(),
                            "login": int(cfg.get("login", 0) or 0),
                            "password": str(cfg.get("password", ""))}
        return result, None
    except (OSError, ValueError, TypeError) as exc:
        return {}, f"Cannot read {MANAGER_STORE.name}: {exc}"


def save_managers(data):
    temporary = None
    try:
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=MANAGER_STORE.parent,
                                prefix=".managers-", suffix=".tmp", delete=False) as file:
            temporary = Path(file.name)
            json.dump(data, file, indent=2)
        temporary.replace(MANAGER_STORE)
        return None
    except (OSError, TypeError) as exc:
        return f"Cannot save managers: {exc}"
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def connect_manager(server, login, password, timeout_ms=30000):
    if MT5Manager is None:
        return None, f"MT5Manager is unavailable: {MT5_IMPORT_ERROR}"
    try:
        api = MT5Manager.ManagerAPI()
    except Exception as exc:
        return None, f"ManagerAPI initialization failed: {exc}"
    pump_mode = _enum_int(1, "ManagerAPI", "EnPumpModes", "PUMP_MODE_USERS")
    errors = []
    for args in [(server, login, password, pump_mode, timeout_ms),
                 (server, login, password, timeout_ms), (server, login, password)]:
        try:
            result = api.Connect(*args)
        except TypeError as exc:
            errors.append(str(exc))
            continue
        except Exception as exc:
            errors.append(str(exc))
            break
        if _call_succeeded(result):
            return api, None
        _, _, message = _unwrap_response(result)
        errors.append(message or _last_error_text())
        break  # Authentication failures are not signature mismatches.
    try:
        api.Disconnect()
    except Exception:
        pass
    return None, "; ".join(errors[-3:]) or "Unable to connect."


def _request_array(api, method_name, args, container_names=()):
    """Reference direct-return request plus output-container fallback."""
    method = getattr(api, method_name, None)
    if method is None:
        return [], f"{method_name} is not available in this wrapper."
    context = f"{method_name}{args}"
    errors = []
    try:
        allow_empty = method_name in {"UserGetByGroup", "DealRequestByGroup", "DailyRequestByGroup",
                                     "DealRequestByLogins", "DailyRequestByLogins", "DealRequest", "DailyRequest"}
        data, error = _response_to_data(method(*args), context, allow_empty=allow_empty)
        if error is None:
            return _as_list(data), None
        errors.append(error)
    except Exception as exc:
        errors.append(f"{context}: {exc}")
    for name in container_names:
        cls = getattr(MT5Manager, name, None)
        if cls is None:
            continue
        try:
            container = cls()
            if _call_succeeded(method(*args, container)):
                return _as_list(container), None
            errors.append(f"{context}: {_last_error_text()}")
        except Exception as exc:
            errors.append(f"{context}: {exc}")
    return [], "; ".join(errors[-3:])


def request_groups(api):
    errors = []
    for args in [("*",), ("",), ()]:
        records, error = _request_array(api, "GroupRequestArray", args, ("GroupArray", "MTGroupArray"))
        if error is None:
            names = [str(g) if isinstance(g, str) else str(_value(g, "Group", "Name", default="")) for g in records]
            names = sorted({name for name in names if name})
            if names:
                return names, None
            errors.append("GroupRequestArray returned no group names.")
        else:
            errors.append(error)
    # Native Python wrapper enumerates cached configurations by position.
    if hasattr(api, "GroupTotal") and hasattr(api, "GroupNext"):
        try:
            code, total, message = _unwrap_response(api.GroupTotal())
            count = _to_int(total)
            if code not in (None, 0) or count is None or count < 0:
                errors.append(f"GroupTotal failed: {message or _last_error_text()}")
            else:
                names, enumeration_errors = set(), []
                for index in range(count):
                    data, error = _response_to_data(api.GroupNext(index), f"GroupNext({index})")
                    if error:
                        enumeration_errors.append(error)
                        continue
                    name = data if isinstance(data, str) else _value(data, "Group", "Name", default="")
                    if name:
                        names.add(str(name))
                    else:
                        enumeration_errors.append(f"GroupNext({index}) returned no group name.")
                if names:
                    return sorted(names), "; ".join(enumeration_errors) or None
                errors.extend(enumeration_errors or ["GroupTotal returned no available groups."])
        except Exception as exc:
            errors.append(f"Group enumeration failed: {exc}")
    # Keep the reference's GroupGet output-container compatibility path.
    cls = getattr(MT5Manager, "GroupArray", None)
    if cls is not None:
        try:
            container = cls()
            if _call_succeeded(api.GroupGet(container)):
                return sorted({str(_value(g, "Group", "Name")) for g in _as_list(container)}), None
        except Exception as exc:
            errors.append(str(exc))
    return [], "; ".join(errors[-3:])


def request_users_by_group(api, group):
    return _request_array(api, "UserGetByGroup", (group,), ("UserArray", "MTUserArray"))


def request_deals_by_group(api, group, from_ts, to_ts):
    return _request_array(api, "DealRequestByGroup", (group, from_ts, to_ts), ("DealArray", "MTDealArray"))


def request_daily_by_group(api, group, from_ts, to_ts):
    return _request_array(api, "DailyRequestByGroup", (group, from_ts, to_ts), ("DailyArray", "MTDailyArray"))


def request_account(api, login):
    rows, error = _request_array(api, "UserAccountGet", (login,), ("UserAccount", "MTAccount"))
    return (rows[0] if rows else None), error


def parse_logins(text):
    parts = [part for part in re.split(r"[,;\s]+", str(text).strip()) if part]
    if any(not re.fullmatch(r"[0-9]+", part) or int(part) <= 0 for part in parts):
        raise ValueError("Enter positive login numbers separated by commas, spaces or new lines.")
    return sorted({int(part) for part in parts})


def resolve_login_scope(api, logins, allowed_groups=None, progress=None):
    users, errors = {}, []
    identifiers = sorted(set(logins))
    bulk_users = {}
    if hasattr(api, "UserRequestByLogins"):
        for offset in range(0, len(identifiers), 500):
            if progress:
                progress(offset, len(identifiers))
            records, error = _request_array(api, "UserRequestByLogins", (identifiers[offset:offset + 500],))
            if error:
                raise ValueError(f"Account lookup failed: {error}")
            for user in records:
                identifier = _to_int(_value(user, "Login"))
                if identifier in identifiers:
                    bulk_users[identifier] = user
    for index, login in enumerate(identifiers):
        if hasattr(api, "UserRequestByLogins"):
            records, error = ([bulk_users[login]] if login in bulk_users else []), None
        else:
            if progress:
                progress(index, len(identifiers))
            records, error = _request_array(api, "UserRequest", (login,), ("UserArray", "MTUserArray"))
        if error and not hasattr(api, "UserRequest"):
            records, error = _request_array(api, "UserGet", (login,))
        user = records[0] if records else None
        group = _value(user, "Group")
        if error or not group or _to_int(_value(user, "Login")) != login:
            errors.append(f"Login {login}: {error or 'Account/group not available from server.'}")
        elif allowed_groups is not None and str(group) not in allowed_groups:
            errors.append(f"Login {login}: group {group} is outside the selected groups.")
        else:
            users[login] = user
    if errors:
        raise ValueError("; ".join(errors))
    if progress:
        progress(len(identifiers), len(identifiers))
    return users


def _request_login_history(api, kind, logins, from_ts, to_ts):
    rows = []
    method = f"{kind}RequestByLogins"
    identifiers = sorted(set(logins))
    if hasattr(api, method):
        for offset in range(0, len(identifiers), 500):
            chunk, error = _request_array(api, method, (identifiers[offset:offset + 500], from_ts, to_ts))
            if error:
                return [], error
            rows.extend(chunk)
        return rows, None
    for login in identifiers:
        chunk, error = _request_array(api, f"{kind}Request", (login, from_ts, to_ts))
        if error:
            return [], f"Login {login}: {error}"
        rows.extend(chunk)
    return rows, None


def request_group_currency(api, group):
    errors = []
    for method in ("GroupRequest", "GroupGet"):
        rows, error = _request_array(api, method, (group,))
        if error:
            errors.append(error)
        elif rows:
            currency = _value(rows[0], "Currency", default="")
            if currency:
                return str(currency), None
    return "Unknown", f"Group {group}: currency unavailable; {'; '.join(errors)}"


DEAL_BALANCE = _enum_int(2, "MTDeal", "EnDealAction", "DEAL_BALANCE")
DEAL_CREDIT = _enum_int(3, "MTDeal", "EnDealAction", "DEAL_CREDIT")
DEAL_CREDIT_ACTIONS = {DEAL_CREDIT, _enum_int(20, "MTDeal", "EnDealAction", "DEAL_SO_COMPENSATION_CREDIT")}
DEAL_BONUS = _enum_int(6, "MTDeal", "EnDealAction", "DEAL_BONUS")
DEAL_CORRECTION = _enum_int(5, "MTDeal", "EnDealAction", "DEAL_CORRECTION")
DEAL_COMPENSATION = _enum_int(19, "MTDeal", "EnDealAction", "DEAL_SO_COMPENSATION")
COMMISSION_ACTIONS = {_enum_int(n, "MTDeal", "EnDealAction", name) for n, name in
                      [(7, "DEAL_COMMISSION"), (8, "DEAL_COMMISSION_DAILY"), (9, "DEAL_COMMISSION_MONTHLY")]}
CLOSED_TRADE_ACTIONS = {_enum_int(n, "MTDeal", "EnDealAction", key) for n, key in
                        [(0, "DEAL_BUY"), (1, "DEAL_SELL"), (13, "DEAL_BUY_CANCELED"), (14, "DEAL_SELL_CANCELED")]}
CLOSED_ENTRIES = {_enum_int(n, "MTDeal", "EnDealEntry", key) for n, key in
                  [(1, "ENTRY_OUT"), (2, "ENTRY_INOUT"), (3, "ENTRY_OUT_BY")]}
FLOW_COLUMNS = ["Deposit", "Credit In", "Credit Out", "Additional", "Withdrawal"]
SOURCE_COLUMNS = ["Opening Equity", "Closing Equity", *FLOW_COLUMNS]
CHARGE_COLUMNS = ["Client Commission", "Client Swap"]
PNL_COLUMNS = ["Client PnL", "Broker PnL", *CHARGE_COLUMNS, "Broker Commission", "Broker Swap",
               "Client PnL Before Posted Charges", "Broker PnL Before Posted Charges"]
MONEY_COLUMNS = ["Opening Equity", "Closing Equity", "Equity Difference", *FLOW_COLUMNS, "Net PnL", "Closed P/L", *PNL_COLUMNS]
REPORT_COLUMNS = ["Login", "Name", "Group", "Currency", "Opening Equity", "Closing Equity",
                  "Equity Difference", "Deposit", "Credit In", "Credit Out", "Additional", "Withdrawal",
                  "Net PnL", "B-Book Result", *PNL_COLUMNS, "Closed P/L", "Opening Source", "Closing Source",
                  "Opening Group", "Closing Group", "Data Quality"]
FORMULA = "(Closing Equity - Opening Equity) - Deposit - Credit In - Additional + Withdrawal + Credit Out"


def calculate_net_pnl(opening_equity, closing_equity, deposit, credit_in, additional, withdrawal, credit_out):
    """Authoritative formula. Keep precision until display/export formatting."""
    return math.fsum([closing_equity, -opening_equity, -deposit, -credit_in,
                      -additional, withdrawal, credit_out])


def b_book_result(net_pnl):
    if _to_float(net_pnl) is None:
        return "UNAVAILABLE"
    if net_pnl == 0:
        return "BREAK-EVEN"
    return "BROKER PROFIT" if net_pnl < 0 else "BROKER LOSS"


def classify_balance_transaction(deal, rules=None):
    """One transaction belongs to at most one flow category.

    Native credit/bonus actions take precedence. Balance comments containing
    whole words credit, bonus or additional support legacy balance postings.
    Other balance postings are deposits/withdrawals. Charges, corrections,
    commissions and trading results remain equity performance, not cash flows.
    """
    action = _to_int(_value(deal, "Action"), -1)
    matches = matching_transaction_rules(deal, rules)
    if matches:
        if action not in {DEAL_BALANCE, DEAL_CORRECTION}:
            raise ValueError("Reviewed flow rules apply only to balance/correction actions.")
        if len(matches) != 1:
            raise ValueError("Multiple reviewed rules match this transaction.")
        rule = matches[0]
        if not rule.get("reason") or _to_int(rule.get("action")) != action:
            raise ValueError("Reviewed rule requires a reason and matching action.")
        amount = _to_float(_value(deal, "Profit"))
        if amount is None or ("deal" in rule and "expected_profit" not in rule) or ("expected_profit" in rule and _to_float(rule.get("expected_profit")) != amount):
            raise ValueError("Reviewed rule amount does not match transaction Profit.")
        category = rule.get("category")
        if category == "Equity performance":
            return None, 0.0
        if category not in FLOW_COLUMNS:
            raise ValueError("Reviewed rule has an invalid flow category.")
        if category in {"Deposit", "Credit In"} and amount < 0 or category in {"Withdrawal", "Credit Out"} and amount > 0:
            raise ValueError("Reviewed rule category conflicts with transaction sign.")
        return category, amount if category == "Additional" else abs(amount)
    comment = str(_value(deal, "Comment", default=""))
    comment_flow = action in {DEAL_BALANCE, DEAL_CORRECTION}
    if action == DEAL_BALANCE and re.fullmatch(r"\s*NON-LOSABLE BONUS OUT\s*\|\s*AUTO\s*", comment, re.I):
        amount = _to_float(_value(deal, "Profit"))
        if amount is None or amount > 0:
            raise ValueError("Bonus-out balance posting requires a finite non-positive amount.")
        return "Withdrawal", -amount
    credit = action in DEAL_CREDIT_ACTIONS or (comment_flow and re.search(r"\bcredit\b", comment, re.I))
    bonus = action == DEAL_BONUS or (comment_flow and re.search(r"\b(bonus|additional)\b", comment, re.I))
    if comment_flow and credit and bonus:
        raise ValueError("Transaction mentions both credit and bonus; flow allocation requires review.")
    if action == DEAL_BALANCE and not credit and not bonus and _charge_posting_kind(deal):
        return None, 0.0  # A posted charge is equity performance, not a withdrawal.
    if not (credit or bonus or action in {DEAL_BALANCE, DEAL_COMPENSATION}):
        return None, 0.0
    amount = _to_float(_value(deal, "Profit"))
    if amount is None:
        raise ValueError("Cash-flow deal has no finite Profit amount.")
    if credit:
        return ("Credit In", amount) if amount >= 0 else ("Credit Out", -amount)
    if bonus or action == DEAL_COMPENSATION:
        return "Additional", amount
    return ("Deposit", amount) if amount >= 0 else ("Withdrawal", -amount)


def matching_transaction_rules(deal, rules):
    """Ticket rules or general action + comment rules; every rule is explicit."""
    matches = []
    for rule in rules or []:
        if not isinstance(rule, dict):
            raise ValueError("Each transaction rule must be an object.")
        ticket_rule = "deal" in rule
        if ticket_rule:
            if _to_int(rule.get("deal"), 0) <= 0 or "login" not in rule:
                raise ValueError("Ticket rules require a positive deal and login.")
            if _to_int(rule["deal"]) != _to_int(_value(deal, "Deal", "Ticket")):
                continue
        elif not rule.get("comment_regex") or "action" not in rule:
            raise ValueError("General rules require action and comment_regex.")
        if "login" in rule and _to_int(rule["login"]) != _to_int(_value(deal, "Login")):
            continue
        if rule.get("group_regex") and not re.search(rule["group_regex"], str(_value(deal, "Group", default="")), re.I):
            continue
        if not ticket_rule and _to_int(rule["action"]) != _to_int(_value(deal, "Action")):
            continue
        if rule.get("comment_regex") and not re.search(rule["comment_regex"], str(_value(deal, "Comment", default="")), re.I):
            continue
        matches.append(rule)
    return matches


def _charge_posting_kind(deal):
    action = _to_int(_value(deal, "Action"), -1)
    if action in COMMISSION_ACTIONS:
        return "Commission"
    if action == DEAL_BALANCE:
        comment = str(_value(deal, "Comment", default=""))
        if re.search(r"\b(credit|bonus|additional)\b", comment, re.I):
            return None
        commission = bool(re.search(r"\bcommission\b", comment, re.I))
        swap = bool(re.search(r"\b(swap|rollover)\b", comment, re.I))
        if commission and swap:
            return "Unallocated charges"
        if commission or swap:
            return "Commission" if commission else "Swap"
    return None


def deal_charges(deal):
    """Signed client postings. Dedicated charge deals use Profit exactly once.

    Trading deals use Commission and Storage/Swap, including opening-entry
    commission. Floating/unposted swap is not inferred from posted history.
    """
    kind = _charge_posting_kind(deal)
    if kind:
        amount = _to_float(_value(deal, "Profit"))
        if kind == "Unallocated charges":
            return {key: None for key in CHARGE_COLUMNS}
        return {"Client Commission": amount if kind == "Commission" else 0.0,
                "Client Swap": amount if kind == "Swap" else 0.0}
    if _to_int(_value(deal, "Action")) in CLOSED_TRADE_ACTIONS:
        return {"Client Commission": _to_float(_value(deal, "Commission")),
                "Client Swap": _pick_float(_value(deal, "Storage"), _value(deal, "Swap"))}
    return dict.fromkeys(CHARGE_COLUMNS, 0.0)


def pnl_views(net_pnl, commission, swap, book_mode="B-Book"):
    """B-book perspective; equity PnL already includes all account charges."""
    net, commission, swap = map(_to_float, (net_pnl, commission, swap))
    before = math.fsum([net, -commission, -swap]) if all(v is not None for v in (net, commission, swap)) else None
    if book_mode not in {"A-Book", "B-Book"}:
        raise ValueError("Choose A-Book or B-Book.")
    broker = (-math.fsum([commission, swap]) if commission is not None and swap is not None else None) if book_mode == "A-Book" else (-net if net is not None else None)
    return {"Client PnL": net, "Broker PnL": broker,
            "Client Commission": commission, "Broker Commission": -commission if commission is not None else None,
            "Client Swap": swap, "Broker Swap": -swap if swap is not None else None,
            "Client PnL Before Posted Charges": before,
            "Broker PnL Before Posted Charges": (0.0 if broker is not None else None) if book_mode == "A-Book" else (-before if before is not None else None)}


def apply_book_mode(frame, book_mode):
    frame = frame.copy()
    for index, row in frame.iterrows():
        views = pnl_views(row['Net PnL'], row['Client Commission'], row['Client Swap'], book_mode)
        for key, value in views.items():
            frame.loc[index, key] = value
        frame.loc[index, 'Broker Result'] = b_book_result(-views['Broker PnL']) if views['Broker PnL'] is not None else 'UNAVAILABLE'
    frame['Book Mode'] = book_mode
    if book_mode == 'A-Book':
        frame = frame.drop(columns=['B-Book Result'], errors='ignore')
    return frame


def _record_time(record, daily=False):
    value = _value(record, "Datetime", "Time") if daily else _value(record, "Time")
    if (value is None or value == 0) and not daily:
        milliseconds = _to_float(_value(record, "TimeMsc"))
        return milliseconds / 1000 if milliseconds is not None else None
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc).timestamp() if value.tzinfo is None else value.timestamp()
    return _to_float(value)


def _snapshot_equity(daily):
    # Do not derive an incomplete equity estimate from balance alone.
    return _pick_float(_value(daily, "Equity"), _value(daily, "ProfitEquity"))


def build_report(api, groups, opening_date, closing_date, flow_start, flow_end,
                 allow_live=False, now=None, progress=None, selected_logins=None,
                 resolved_users=None):
    """Fresh per-run retrieval. API clients and credentials never share a cache."""
    now = now or datetime.now(timezone.utc)
    transaction_rules = load_transaction_rules()
    if opening_date > closing_date or closing_date > now.date():
        raise ValueError("Equity dates must be ordered and cannot be in the future (UTC).")
    if flow_start > flow_end and opening_date != closing_date:
        raise ValueError("Transaction start must not be after transaction end.")
    groups = sorted(set(groups))
    login_filter = set(selected_logins) if selected_logins is not None else None
    if login_filter is not None:
        if not login_filter:
            raise ValueError("Select at least one login.")
        resolved_users = resolved_users or resolve_login_scope(api, login_filter, allowed_groups=set(groups))
        if any(login not in resolved_users or str(_value(resolved_users[login], "Group")) not in groups for login in login_filter):
            raise ValueError("Selected login membership does not match the report groups.")
        groups = sorted({str(_value(resolved_users[login], "Group")) for login in login_filter})
    warnings, rows, audit, diagnostics = [], [], [], []
    excluded_new_accounts = 0
    coverage = True
    seen_tickets, login_groups = {}, {}
    from_ts = _date_bounds_utc(flow_start)[0]
    to_ts = min(_date_bounds_utc(flow_end)[1], int(now.timestamp()))
    for group_index, group in enumerate(groups):
        if progress is not None:
            progress(group_index, len(groups), group)
        local, users_by_login, daily_maps = [], {}, {}
        diagnostic = {"Group": group, "Users": 0, "Opening Daily Rows": 0,
                      "Closing Daily Rows": 0, "Deals": 0, "Accounts Included": 0,
                      "Created After Closing": 0, "Request Errors": []}
        currency, error = request_group_currency(api, group)
        if error:
            warnings.append(error)
        group_logins = [login for login in (login_filter or []) if str(_value(resolved_users[login], "Group")) == group]
        if login_filter is not None and not group_logins:
            continue
        users, error = ([resolved_users[login] for login in group_logins], None) if login_filter is not None else request_users_by_group(api, group)
        if error:
            coverage = False
            diagnostic["Request Errors"].append(error)
            warnings.append(f"Group {group}: account universe may be incomplete. {error}")
        for user in users:
            login = _to_int(_value(user, "Login"))
            user_group = _value(user, "Group")
            if user_group and str(user_group) != group:
                warnings.append(f"Group {group}: excluded login {login} returned in group {user_group}.")
                continue
            if login is not None:
                users_by_login[login] = user
        diagnostic["Users"] = len(users_by_login)
        for day in set((opening_date, closing_date)):
            start, end = _date_bounds_utc(day)
            daily, error = (_request_login_history(api, "Daily", group_logins, start, min(end, int(now.timestamp())))
                            if login_filter is not None else request_daily_by_group(api, group, start, min(end, int(now.timestamp()))))
            if error:
                diagnostic["Request Errors"].append(error)
                warnings.append(f"Group {group}, snapshot {day}: {error}")
            latest = {}
            for record in daily:
                login = _to_int(_value(record, "Login"))
                if login_filter is not None and login not in group_logins:
                    continue
                stamp = _record_time(record, daily=True)
                record_group = _value(record, "Group")
                if record_group and str(record_group) != group and login not in users_by_login:
                    warnings.append(f"Group {group}, snapshot {day}, login {login}: historical group {record_group} differs and current membership could not be verified.")
                    continue
                if login is None or stamp is None or not start <= stamp <= min(end, now.timestamp()):
                    warnings.append(f"Group {group}, snapshot {day}: ignored row with missing/out-of-range login/time.")
                    continue
                if login not in latest or stamp > latest[login][0]:
                    latest[login] = (stamp, record)
            daily_maps[day] = {login: record for login, (_, record) in latest.items()}
            if day == opening_date:
                diagnostic["Opening Daily Rows"] = len(latest)
            if day == closing_date:
                diagnostic["Closing Daily Rows"] = len(latest)
        deals, error = ((_request_login_history(api, "Deal", group_logins, from_ts, to_ts)
                        if login_filter is not None else request_deals_by_group(api, group, from_ts, to_ts))
                        if from_ts <= to_ts else ([], None))
        flows_ok = error is None
        if error:
            diagnostic["Request Errors"].append(error)
            warnings.append(f"Group {group}: transaction data unavailable; Net PnL is incomplete. {error}")
        diagnostic["Deals"] = len(deals)
        flows = defaultdict(lambda: {key: [] for key in [*FLOW_COLUMNS, "Closed P/L", *CHARGE_COLUMNS]})
        bad_logins = set()
        uncertain_columns = defaultdict(set)
        for deal in deals:
            login = _to_int(_value(deal, "Login"))
            if login_filter is not None and login not in group_logins:
                continue
            stamp = _record_time(deal)
            if login is None:
                flows_ok = False
                warnings.append(f"Group {group}: deal missing Login; flow completeness cannot be verified.")
                continue
            if stamp is None or stamp <= 0:
                bad_logins.add(login)
                uncertain_columns[login].update(FLOW_COLUMNS)
                uncertain_columns[login].update(CHARGE_COLUMNS)
                warnings.append(f"Group {group}, login {login}: deal missing time; not classified.")
                continue
            if not from_ts <= stamp < to_ts + 1:
                continue
            # A stable MT5 deal ticket prevents duplicate counting across arrays/groups.
            ticket = _to_int(_value(deal, "Deal", "Ticket"), 0)
            if ticket > 0:
                fingerprint = tuple(str(_value(deal, key, default="")) for key in
                                    ("Login", "Time", "TimeMsc", "Action", "Entry", "Profit", "Commission", "Storage", "Swap", "Comment"))
                if ticket in seen_tickets:
                    if seen_tickets[ticket] != fingerprint:
                        raise ValueError(f"Deal {ticket} has conflicting duplicate records; reconcile history before calculating PnL.")
                    continue
                seen_tickets[ticket] = fingerprint
            else:
                bad_logins.add(login)
                uncertain_columns[login].update(FLOW_COLUMNS)
                uncertain_columns[login].update(CHARGE_COLUMNS)
                warnings.append(f"Group {group}, login {login}: deal lacks a ticket; duplicate detection unavailable.")
            # Initialize historical accounts without a bare expression:
            # Keep deal statistics explicit.
            deal_stats = flows[login]
            try:
                rule_record = {"Login": login, "Deal": ticket, "Action": _value(deal, "Action"),
                               "Profit": _value(deal, "Profit"), "Comment": _value(deal, "Comment", default=""), "Group": group}
                category, amount = classify_balance_transaction(rule_record, transaction_rules)
            except ValueError as exc:
                bad_logins.add(login)
                # Missing amount affects its classification, not every known flow.
                action = _to_int(_value(deal, "Action"), -1)
                if action in DEAL_CREDIT_ACTIONS:
                    uncertain_columns[login].update(["Credit In", "Credit Out"])
                elif action == DEAL_BONUS:
                    uncertain_columns[login].add("Additional")
                else:
                    uncertain_columns[login].update(FLOW_COLUMNS)
                warnings.append(f"Group {group}, login {login}, deal {ticket}: {exc}")
                category, amount = "Unclassified", None
            action = _to_int(_value(deal, "Action"), -1)
            charges = deal_charges(deal)
            for key, value in charges.items():
                if value is None:
                    uncertain_columns[login].add(key)
                    warnings.append(f"Group {group}, login {login}, deal {ticket}: {key} is missing or unallocated; charge attribution is incomplete.")
                else:
                    deal_stats[key].append(value)
            if category in FLOW_COLUMNS:
                deal_stats[category].append(amount)
            if action in CLOSED_TRADE_ACTIONS and _to_int(_value(deal, "Entry")) in CLOSED_ENTRIES:
                profit = _to_float(_value(deal, "Profit"))
                if profit is not None:
                    deal_stats["Closed P/L"].append(profit)
            if action not in range(21):
                bad_logins.add(login)
                uncertain_columns[login].update(FLOW_COLUMNS)
                uncertain_columns[login].update(CHARGE_COLUMNS)
                warnings.append(f"Group {group}, login {login}, deal {ticket}: unknown action {action}; review classification.")
            matched_rules = matching_transaction_rules(rule_record, transaction_rules)
            reviewed = bool(matched_rules)
            if action == DEAL_CORRECTION and category is None and not reviewed and _to_float(_value(deal, "Profit")) != 0:
                warnings.append(f"Group {group}, login {login}, deal {ticket}: correction amount {_value(deal, 'Profit')} has no explicit credit/bonus classification; Additional and Net PnL require review. Comment: {_value(deal, 'Comment', default='')}")
                bad_logins.add(login)
                uncertain_columns[login].add("Additional")
                category, amount = "Correction requires review", None
            audit.append({"Login": login, "Group": group, "Symbol": str(_value(deal, "Symbol", default="") or ""), "Deal": ticket or None,
                          "Time UTC": datetime.fromtimestamp(stamp, timezone.utc).isoformat(),
                          "Action": action, "Raw Amount": _to_float(_value(deal, "Profit")),
                          "Category": category or "Equity performance", "Reported Amount": amount,
                          **charges,
                          "Review": "Unresolved" if category in {"Unclassified", "Correction requires review"} else "Reviewed rule" if reviewed else "",
                          "Review Reason": "; ".join(str(rule.get("reason", "")) for rule in matched_rules),
                          "Comment": str(_value(deal, "Comment", default=""))})
        logins = set(users_by_login) | set(flows) | bad_logins
        for snapshot in daily_maps.values():
            logins.update(snapshot)
        # Recover historical accounts missing from group snapshots by login.
        if login_filter is None and hasattr(api, "DailyRequestByLogins"):
            for day in daily_maps:
                missing = sorted(logins - set(daily_maps[day]))
                if not missing:
                    continue
                start, end = _date_bounds_utc(day)
                recovered, error = _request_login_history(api, "Daily", missing, start, min(end, int(now.timestamp())))
                if error:
                    warnings.append(f"Group {group}, snapshot {day}: targeted recovery failed. {error}")
                for record in recovered:
                    identifier = _to_int(_value(record, "Login"))
                    stamp = _record_time(record, daily=True)
                    if identifier in missing and stamp is not None and start <= stamp <= min(end, now.timestamp()):
                        previous = daily_maps[day].get(identifier)
                        if previous is None or stamp > _record_time(previous, daily=True):
                            daily_maps[day][identifier] = record
        for login in sorted(logins):
            user = users_by_login.get(login)
            registration = _to_float(_value(user, "Registration"))
            historical_evidence = login in flows or any(login in snapshot for snapshot in daily_maps.values())
            if registration is not None and registration > _date_bounds_utc(closing_date)[1] and not historical_evidence:
                # A present-day user created after this report did not belong to
                # its historical account universe; it must not poison the totals.
                excluded_new_accounts += 1
                diagnostic["Created After Closing"] += 1
                continue
            if login in login_groups:
                coverage = False
                warnings.append(f"Login {login} appeared in groups {login_groups[login]} and {group}; duplicate account excluded, review group scope.")
                continue
            login_groups[login] = group
            quality, values, sources = [], {}, {}
            account = None
            for label, day in (("Opening", opening_date), ("Closing", closing_date)):
                daily = daily_maps[day].get(login)
                equity = _snapshot_equity(daily)
                source = f"Daily {day} UTC" if equity is not None else "Missing"
                if equity is None and registration is not None and registration > _date_bounds_utc(day)[1]:
                    equity = 0.0
                    source = f"Not yet registered: {datetime.fromtimestamp(registration, timezone.utc).isoformat()}"
                if equity is None and allow_live and day == now.date():
                    if account is None:
                        account, error = request_account(api, login)
                        if error:
                            warnings.append(f"Group {group}, login {login}: {error}")
                    equity = _pick_float(_value(account, "Equity"))
                    if equity is not None:
                        source = f"Live fallback, fetched {datetime.now(timezone.utc).isoformat()}"
                        quality.append(f"{label} is a live provisional snapshot")
                if equity is None:
                    quality.append(f"Missing {label.lower()} equity for {day}")
                    warnings.append(f"Group {group}, login {login}: {label} equity missing for {day}; no historical live substitution.")
                values[f"{label} Equity"] = equity
                sources[f"{label} Source"] = source
            stats = flows[login]
            row = {"Login": login, "Name": str(_value(user, "Name", default="") or
                    _value(daily_maps[closing_date].get(login), "Name", default="")), "Group": group,
                   "Currency": currency, **values, **sources,
                   "Opening Group": str(_value(daily_maps[opening_date].get(login), "Group", default="")),
                   "Closing Group": str(_value(daily_maps[closing_date].get(login), "Group", default=""))}
            snapshot_currencies = {str(_value(daily_maps[day].get(login), "Currency")) for day in daily_maps
                                   if _value(daily_maps[day].get(login), "Currency")}
            if len(snapshot_currencies) == 1:
                row["Currency"] = snapshot_currencies.pop()
                if currency != "Unknown" and row["Currency"] != currency:
                    quality.append("Snapshot currency differs from current group currency; flow currency requires review")
            elif len(snapshot_currencies) > 1:
                row["Currency"] = "Unknown"
                quality.append("Currency changed between snapshots; conversion required")
            if row["Currency"] == "Unknown":
                quality.append("Unknown currency")
            for key in FLOW_COLUMNS:
                row[key] = math.fsum(stats[key]) if flows_ok and key not in uncertain_columns[login] else None
            row["Closed P/L"] = math.fsum(stats["Closed P/L"]) if flows_ok else None
            if not flows_ok or login in bad_logins:
                quality.append("Transaction data incomplete or requires review")
            if uncertain_columns[login]:
                quality.append("Unresolved fields: " + ", ".join(sorted(uncertain_columns[login])))
            if not coverage:
                quality.append("Group account coverage incomplete")
            row["Equity Difference"] = (values["Closing Equity"] - values["Opening Equity"]
                                         if all(value is not None for value in values.values()) else None)
            row["Net PnL"] = calculate_net_pnl(*(row[key] for key in
                ["Opening Equity", "Closing Equity", "Deposit", "Credit In", "Additional", "Withdrawal", "Credit Out"])) if all(row[k] is not None for k in SOURCE_COLUMNS) else None
            if len({str(_value(daily_maps[day].get(login), "Currency")) for day in daily_maps
                    if _value(daily_maps[day].get(login), "Currency")}) > 1:
                row["Net PnL"] = None
                row["Equity Difference"] = None
            row["B-Book Result"] = b_book_result(row["Net PnL"])
            charge_totals = {key: math.fsum(stats[key]) if flows_ok and key not in uncertain_columns[login] else None for key in CHARGE_COLUMNS}
            row.update(pnl_views(row["Net PnL"], charge_totals["Client Commission"], charge_totals["Client Swap"]))
            if any(value is None for value in charge_totals.values()):
                quality.append("Posted commission/swap attribution incomplete")
            row["Data Quality"] = "; ".join(quality) or "Complete"
            local.append(row)
        rows.extend(local)
        diagnostic["Accounts Included"] = len(local)
        diagnostic["Request Errors"] = "; ".join(diagnostic["Request Errors"])
        diagnostics.append(diagnostic)
    if progress is not None:
        progress(len(groups), len(groups), "Complete")
    frame = pd.DataFrame(rows, columns=REPORT_COLUMNS)
    if not coverage and not frame.empty:
        frame["Data Quality"] = frame["Data Quality"].map(lambda q: q if "coverage incomplete" in q else q + "; Group account coverage incomplete")
    if closing_date == now.date():
        warnings.append("The closing date is the current UTC day. End-of-day equity and transaction history are not yet final.")
        if not frame.empty:
            frame["Data Quality"] = frame["Data Quality"] + "; Current UTC day is provisional"
    expected = (opening_date + timedelta(days=1), closing_date)
    if (flow_start, flow_end) != expected:
        warnings.append("Custom transaction range differs from the interval between equity snapshots; the report may not reconcile as a period PnL.")
    return {"accounts": frame, "warnings": list(dict.fromkeys(warnings)), "audit": pd.DataFrame(audit),
            "diagnostics": pd.DataFrame(diagnostics), "excluded_new_accounts": excluded_new_accounts,
            "coverage": coverage, "opening": opening_date, "closing": closing_date,
            "flow_start": flow_start, "flow_end": flow_end, "groups": groups,
            "logins": sorted(login_filter) if login_filter is not None else None,
            "generated": datetime.now(timezone.utc).isoformat(), "aligned": (flow_start, flow_end) == expected}


def aggregate_summary(frame, coverage=True, aligned=True, complete_only=False):
    """Show known source subtotals; calculate PnL only for a coherent cohort.

    Missing values never become zero. The All Clients PnL remains unavailable
    when inputs are incomplete. A separate, explicitly scoped summary can use
    only accounts for which all seven source values have been retrieved.
    """
    summaries = []
    if frame.empty:
        return pd.DataFrame()
    grouping = frame["Currency"].where(frame["Currency"] != "Unknown", "Unknown (" + frame["Group"] + ")")
    for currency, subset in frame.groupby(grouping, dropna=False, sort=True):
        total_accounts = len(subset)
        complete_mask = subset[SOURCE_COLUMNS].apply(lambda column: column.map(lambda v: _to_float(v) is not None)).all(axis=1)
        complete_mask &= ~subset["Data Quality"].str.contains("Currency changed", regex=False)
        complete_accounts = int(complete_mask.sum())
        if complete_only:
            subset = subset.loc[complete_mask]
            if subset.empty:
                continue
        row = {"Scope": "Accounts with complete source data" if complete_only else "All Clients",
               "Currency": currency, "Accounts": len(subset), "Total Accounts": total_accounts,
               "Complete Accounts": complete_accounts, "Excluded Accounts": total_accounts - len(subset)}
        for key in SOURCE_COLUMNS:
            values = [_to_float(v) for v in subset[key]]
            known = [v for v in values if v is not None]
            row[key] = math.fsum(known) if known else None
            row[f"Missing {key}"] = len(values) - len(known)
        snapshots_complete = row["Missing Closing Equity"] == row["Missing Opening Equity"] == 0
        row["Equity Difference"] = row["Closing Equity"] - row["Opening Equity"] if snapshots_complete else None
        row["Net PnL"] = calculate_net_pnl(*(row[key] for key in
            ["Opening Equity", "Closing Equity", "Deposit", "Credit In", "Additional", "Withdrawal", "Credit Out"])) if all(row[f"Missing {k}"] == 0 for k in SOURCE_COLUMNS) else None
        if subset["Data Quality"].str.contains("Currency changed", regex=False).any():
            row["Net PnL"] = None
            row["Equity Difference"] = None
        row["B-Book Result"] = b_book_result(row["Net PnL"])
        charge_totals = {}
        for key in CHARGE_COLUMNS:
            values = [_to_float(value) for value in subset[key]] if key in subset else [None] * len(subset)
            row[f"Missing {key}"] = sum(value is None for value in values)
            charge_totals[key] = math.fsum(values) if all(value is not None for value in values) else None
        modes = subset['Book Mode'].unique() if 'Book Mode' in subset else ['B-Book']
        if len(modes) != 1:
            raise ValueError("Mixed book modes cannot share a summary.")
        row['Book Mode'] = modes[0]
        row.update(pnl_views(row["Net PnL"], charge_totals["Client Commission"], charge_totals["Client Swap"], modes[0]))
        row['Broker Result'] = b_book_result(-row['Broker PnL']) if row['Broker PnL'] is not None else 'UNAVAILABLE'
        row["Data Quality"] = "Complete" if coverage and aligned and total_accounts == len(subset) and subset["Data Quality"].eq("Complete").all() else "INCOMPLETE / PROVISIONAL"
        if modes[0] == 'A-Book':
            row.pop('B-Book Result', None)
        summaries.append(row)
    return pd.DataFrame(summaries)


def reconciliation(summary):
    steps = [("Equity Difference", "Equity Difference", 1), ("Less: Deposit", "Deposit", -1),
             ("Less: Credit In", "Credit In", -1), ("Less: Additional (Bonus)", "Additional", -1),
             ("Add: Withdrawal", "Withdrawal", 1), ("Add: Credit Out", "Credit Out", 1),
             ("Net PnL", "Net PnL", 1)]
    return pd.DataFrame([{"Component": label, "Contribution": sign * summary[key] if _to_float(summary[key]) is not None else None} for label, key, sign in steps])


def _safe_export(frame):
    frame = frame.copy()
    for key in frame.select_dtypes(include=["object", "str"]).columns:
        frame[key] = frame[key].map(lambda value: "'" + value if isinstance(value, str) and value.lstrip().startswith(("=", "+", "-", "@")) else value)
    return frame


def csv_export(frame):
    return _safe_export(frame).to_csv(index=False, float_format="%.2f", na_rep="MISSING").encode("utf-8-sig")


def group_transfer_reconciliation(accounts, selected_groups):
    """Show historical group movement within the current-account report scope."""
    columns = ["Login", "Currency", "Current Group", "Opening Group", "Closing Group",
               "Opening Equity", "Closing Equity", "Transfer Status"]
    selected = set(selected_groups)
    rows = []
    for _, account in accounts.iterrows():
        opening = str(account.get("Opening Group") or "").strip()
        closing = str(account.get("Closing Group") or "").strip()
        current = str(account.get("Group") or "").strip()
        if not opening or not closing:
            status = "Historical group unavailable"
        elif opening != closing:
            if opening not in selected and closing in selected:
                status = "Entered selected groups"
            elif opening in selected and closing not in selected:
                status = "Left selected groups"
            else:
                status = "Changed historical group"
        elif closing != current:
            status = "Changed group after closing"
        else:
            continue
        rows.append({"Login": account["Login"], "Currency": account["Currency"],
                     "Current Group": current, "Opening Group": opening,
                     "Closing Group": closing, "Opening Equity": account["Opening Equity"],
                     "Closing Equity": account["Closing Equity"], "Transfer Status": status})
    return pd.DataFrame(rows, columns=columns)


def _reference_sheet(workbook, name, expected_start, expected_end):
    """Read the standard MT5 workbook layout and reject dates from another run."""
    if name not in workbook.sheetnames:
        raise ValueError(f"Reference workbook is missing the {name} sheet.")
    sheet = workbook[name]
    period = str(sheet.cell(2, 1).value or "")
    dates = re.findall(r"\d{4}\.\d{2}\.\d{2}", period)
    expected = [expected_start.strftime("%Y.%m.%d"), expected_end.strftime("%Y.%m.%d")]
    if dates[:2] != expected:
        raise ValueError(f"{name} dates {dates[:2]} differ from report dates {expected}.")
    records = list(sheet.values)
    if len(records) < 3:
        raise ValueError(f"{name} has no header row.")
    header = [str(value).strip() if value is not None else "" for value in records[2]]
    if "Login" not in header:
        raise ValueError(f"{name} has no Login column.")
    rows = {}
    for values in records[3:]:
        record = dict(zip(header, values))
        login = _to_int(record.get("Login"))
        if login is None or login <= 0:
            continue  # MT5 totals and captions are not account rows.
        if login in rows:
            raise ValueError(f"{name} contains duplicate login {login}.")
        rows[login] = record
    return rows


def compare_mt5_workbook(report, workbook_bytes):
    """Compare per-login MT5 equity and directly named summary movements."""
    try:
        from openpyxl import load_workbook
    except ImportError as exc:
        raise ValueError("Install openpyxl to compare MT5 workbooks.") from exc
    workbook = load_workbook(io.BytesIO(workbook_bytes), read_only=True, data_only=True)
    try:
        opening = _reference_sheet(workbook, "OE", report["opening"], report["opening"])
        closing = _reference_sheet(workbook, "CE", report["closing"], report["closing"])
        summary = _reference_sheet(workbook, "Summ", report["flow_start"], report["flow_end"])
    finally:
        workbook.close()
    accounts = report["accounts"].set_index("Login", drop=False)
    comparisons = []
    specifications = [
        ("OE", opening, "Equity", "Opening Equity"),
        ("CE", closing, "Equity", "Closing Equity"),
        ("Summ", summary, "Deposit", "Deposit"),
        ("Summ", summary, "Withdraw", "Withdrawal"),
        ("Summ", summary, "Additional", "Additional"),
        ("Summ", summary, "Commission", "Client Commission"),
        ("Summ", summary, "Swap", "Client Swap"),
    ]
    for sheet_name, reference in [("OE", opening), ("CE", closing), ("Summ", summary)]:
        for login in sorted(set(accounts.index) ^ set(reference)):
            comparisons.append({"Sheet": sheet_name, "Field": "Account scope", "Login": login,
                                "App": None, "MT5": None, "Difference": None,
                                "Status": "App only" if login in accounts.index else "MT5 only"})
    for sheet_name, reference, reference_field, app_field in specifications:
        if reference and reference_field not in next(iter(reference.values())):
            raise ValueError(f"{sheet_name} has no {reference_field} column.")
        for login in sorted(set(accounts.index) & set(reference)):
            app_value = _to_float(accounts.at[login, app_field])
            raw = reference.get(login, {}).get(reference_field)
            mt5_value = _to_float(raw)
            if sheet_name == "Summ" and reference_field == "Withdraw" and mt5_value is not None:
                mt5_value = abs(mt5_value)  # MT5 exports signed withdrawals; the app shows a positive magnitude.
            if app_value is None or mt5_value is None:
                status = "Missing value"
            elif abs(app_value - mt5_value) > 0.005:
                status = "Different"
            else:
                status = "Match"
            if status != "Match":
                comparisons.append({"Sheet": sheet_name, "Field": app_field, "Login": login,
                                    "App": app_value, "MT5": mt5_value,
                                    "Difference": app_value - mt5_value if app_value is not None and mt5_value is not None else None,
                                    "Status": status})
    return pd.DataFrame(comparisons, columns=["Sheet", "Field", "Login", "App", "MT5", "Difference", "Status"])


def excel_export(report, summary):
    output = io.BytesIO()
    metadata = pd.DataFrame([{"Field": key, "Value": str(report[key])} for key in
                            ["opening", "closing", "flow_start", "flow_end", "groups", "logins", "generated", "aligned", "coverage"]] +
                           [{"Field": "Net PnL formula", "Value": FORMULA},
                            {"Field": "Book mode", "Value": report.get('book_mode', 'B-Book')},
                            {"Field": "Broker policy", "Value": "B-Book: -Client PnL. A-Book is gross posted commission and swap income: -Client Commission - Client Swap. LP and hedge costs and markup income are not supplied."},
                            {"Field": "Reconciliation policy", "Value": "Compare identical account scope, currency and UTC dates. Equity PnL includes changes in floating P/L and unposted swap; Closed P/L alone need not match. Missing snapshots are not zero. Corrections require reviewed allocation. Current membership may omit deleted/moved accounts not returned by server history."},
                            {"Field": "Charge policy", "Value": "Posted deal Commission/Storage and dedicated charge postings. Already included in equity PnL; never added twice. Floating/unposted swap remains in equity PnL."}])
    with pd.ExcelWriter(output, engine="openpyxl") as writer:
        sheets = [("Accounts", report["accounts"]), ("All Clients", summary),
                            ("Transactions", report["audit"]), ("Warnings", pd.DataFrame({"Warning": report["warnings"]})),
                            ("Report Scope", metadata)]
        available = aggregate_summary(report["accounts"], report["coverage"], report["aligned"], complete_only=True)
        if not available.empty and available["Excluded Accounts"].gt(0).any():
            sheets.append(("Available Accounts", available))
        if "diagnostics" in report:
            sheets.append(("Retrieval Diagnostics", report["diagnostics"]))
        transfers = group_transfer_reconciliation(report["accounts"], report["groups"])
        sheets.append(("Group Transfers", transfers))
        if "comparison" in report:
            sheets.append(("MT5 Comparison", report["comparison"]))
        for name, frame in sheets:
            _safe_export(frame).to_excel(writer, sheet_name=name, index=False, na_rep="MISSING")
            worksheet = writer.sheets[name]
            worksheet.freeze_panes = "A2"
            worksheet.auto_filter.ref = worksheet.dimensions
            for column in worksheet.columns:
                worksheet.column_dimensions[column[0].column_letter].width = min(55, max(16, len(str(column[0].value)) + 3))
                for cell in column[1:]:
                    if isinstance(cell.value, (float, int)) and column[0].value in [*MONEY_COLUMNS, "Raw Amount", "Reported Amount"]:
                        cell.number_format = "#,##0.00;[Red]-#,##0.00"
    return output.getvalue()


def filter_groups(groups, query):
    query = str(query).strip().lower()
    if not query:
        return list(groups)
    if any(char in query for char in "*?"):
        # MT5 group names often contain literal brackets, e.g. real\[EWP].
        # Only * and ? are search wildcards; brackets are part of the name.
        pattern = query.replace("[", "[[]")
        return [group for group in groups if fnmatch.fnmatchcase(group.lower(), pattern)]
    return [group for group in groups if query in group.lower()]




def _money(value, signed=False):
    number = _to_float(value)
    if number is None:
        return "MISSING"
    number = 0.0 if abs(number) < 0.005 else number
    return f"{number:+,.2f}" if signed else f"{number:,.2f}"




def source_gaps(frame):
    """Expose the exact accounts and fields that prevent full-scope PnL."""
    rows = []
    for _, account in frame.iterrows():
        missing = [key for key in SOURCE_COLUMNS if _to_float(account[key]) is None]
        if missing:
            rows.append({"Login": account["Login"], "Name": account["Name"], "Group": account["Group"],
                         "Currency": account["Currency"], "Missing fields": ", ".join(missing),
                         "Reason": account["Data Quality"]})
    return pd.DataFrame(rows)




class BusinessLogicTests(unittest.TestCase):
    """Regression checks: python -m unittest reporting_core.BusinessLogicTests."""

    def test_group_transfer_reconciliation(self):
        accounts = pd.DataFrame([
            {"Login": 10, "Currency": "USD", "Group": "selected", "Opening Group": "previous",
             "Closing Group": "selected", "Opening Equity": 100, "Closing Equity": 100},
            {"Login": 11, "Currency": "USD", "Group": "selected", "Opening Group": "selected",
             "Closing Group": "selected", "Opening Equity": 0, "Closing Equity": 0},
        ])
        transfers = group_transfer_reconciliation(accounts, ["selected"])
        self.assertEqual(transfers["Login"].tolist(), [10])
        self.assertEqual(transfers.iloc[0]["Transfer Status"], "Entered selected groups")

    def test_mt5_workbook_comparison_dates_scope_and_withdrawal_sign(self):
        from openpyxl import Workbook
        opening, closing = datetime(2026, 10, 9).date(), datetime(2026, 10, 16).date()
        workbook = Workbook()
        workbook.remove(workbook.active)
        for name, start, end, headers, values in [
            ("OE", opening, opening, ["Login", "Equity"], [[10, 100], [20, 50]]),
            ("CE", closing, closing, ["Login", "Equity"], [[10, 80]]),
            ("Summ", opening + timedelta(days=1), closing,
             ["Login", "Deposit", "Withdraw", "Additional", "Commission", "Swap"],
             [[10, 0, -20, 0, -2, 0]]),
        ]:
            sheet = workbook.create_sheet(name)
            sheet.append(["MT5 Report"])
            sheet.append([f"for '*' from '{start:%Y.%m.%d}' to '{end:%Y.%m.%d}'"])
            sheet.append(headers)
            for values_row in values:
                sheet.append(values_row)
        stream = io.BytesIO()
        workbook.save(stream)
        account = {key: 0.0 for key in SOURCE_COLUMNS}
        account.update({"Login": 10, "Opening Equity": 100, "Closing Equity": 80,
                        "Withdrawal": 20, "Client Commission": -2, "Client Swap": 0})
        report = {"accounts": pd.DataFrame([account]), "opening": opening, "closing": closing,
                  "flow_start": opening + timedelta(days=1), "flow_end": closing}
        differences = compare_mt5_workbook(report, stream.getvalue())
        self.assertEqual(differences[["Sheet", "Field", "Login", "Status"]].values.tolist(),
                         [["OE", "Account scope", 20, "MT5 only"]])
        report["closing"] = opening
        with self.assertRaisesRegex(ValueError, "CE dates"):
            compare_mt5_workbook(report, stream.getvalue())

    def test_required_scenarios(self):
        scenarios = [((0, 33073.92, 51000, 0, 200, 20000, 0), 1873.92, "BROKER LOSS"),
                     ((100000, 90000, 0, 0, 0, 0, 0), -10000, "BROKER PROFIT"),
                     ((100000, 102000, 0, 2000, 0, 0, 0), 0, "BREAK-EVEN"),
                     ((100000, 98000, 0, 0, 0, 0, 2000), 0, "BREAK-EVEN"),
                     ((100000, 100000, 0, 0, -500, 0, 0), 500, "BROKER LOSS")]
        for args, expected, result in scenarios:
            with self.subTest(args=args):
                actual = calculate_net_pnl(*args)
                self.assertAlmostEqual(actual, expected, places=8)
                self.assertEqual(b_book_result(actual), result)

    def test_transaction_signs(self):
        for action, amount, expected in [(DEAL_CREDIT, 2000, ("Credit In", 2000)),
                                         (DEAL_CREDIT, -2000, ("Credit Out", 2000)),
                                         (DEAL_BONUS, -500, ("Additional", -500)),
                                         (DEAL_BALANCE, 51000, ("Deposit", 51000)),
                                         (DEAL_BALANCE, -20000, ("Withdrawal", 20000))]:
            self.assertEqual(classify_balance_transaction({"Action": action, "Profit": amount}), expected)
        self.assertEqual(classify_balance_transaction({"Action": DEAL_BALANCE, "Profit": -200, "Comment": "bonus reversal"}), ("Additional", -200))
        self.assertEqual(classify_balance_transaction({"Action": DEAL_BALANCE, "Profit": -2000, "Comment": "credit removal"}), ("Credit Out", 2000))
        self.assertEqual(classify_balance_transaction({"action": 20, "profit": -2000}), ("Credit Out", 2000))
        self.assertEqual(_snapshot_equity({"profit_equity": 123.45}), 123.45)
        self.assertEqual(_record_time({"Time": 0, "time_msc": 1000500}), 1000.5)

    def test_unrounded_summary_and_missing_values(self):
        rows = []
        for value in [0.004, 0.004]:
            row = {k: 0.0 for k in SOURCE_COLUMNS}
            row.update({"Closing Equity": value, "Currency": "USD", "Group": "test", "Data Quality": "Complete"})
            rows.append(row)
        frame = pd.DataFrame(rows)
        total = aggregate_summary(frame).iloc[0]
        self.assertAlmostEqual(total["Net PnL"], 0.008)
        self.assertEqual(_money(total["Net PnL"]), "0.01")
        frame.loc[0, "Opening Equity"] = float("nan")
        self.assertIsNone(aggregate_summary(frame).iloc[0]["Net PnL"])

    def test_api_status(self):
        self.assertFalse(_call_succeeded((7, None, "denied")))
        self.assertFalse(_call_succeeded(7))
        self.assertTrue(_call_succeeded(0))
        self.assertTrue(_call_succeeded(True))
        self.assertEqual(_response_to_data((0, [], ""), "test"), ([], None))
        self.assertEqual(_response_to_data((1, None, ""), "test"), ([], None))
        self.assertEqual(_response_to_data({"retcode": 0, "data": [{"Login": 1}]}, "test"), ([{"Login": 1}], None))

    @staticmethod
    def _fake_api(missing_opening=False, fail_deals=False):
        class FakeAPI:
            account_calls = 0
            groups_requested = []

            def GroupRequest(self, group):
                self.groups_requested.append(group)
                return {"Currency": "USD"}

            def UserGetByGroup(self, group):
                return (0, [{"Login": 10, "Name": "Client", "Group": group}], "")

            def DailyRequestByGroup(self, group, start, end):
                day = datetime.fromtimestamp(start, timezone.utc).day
                if day == 1 and missing_opening:
                    return []
                return [{"Login": 10, "Group": group, "Datetime": end,
                         "ProfitEquity": 0 if day == 1 else 33073.92,
                         "Credit": 99999, "DailyCredit": 99999, "Currency": "USD"}]

            def DealRequestByGroup(self, group, start, end):
                if fail_deals:
                    return (7, None, "History access denied")
                deposits = {"Login": 10, "Deal": 101, "Time": start, "Action": DEAL_BALANCE, "Profit": 51000}
                return [deposits, dict(deposits),
                        {"Login": 10, "Deal": 102, "Time": start, "Action": DEAL_BALANCE, "Profit": -20000},
                        {"Login": 10, "Deal": 103, "Time": end, "Action": DEAL_BONUS, "Profit": 200},
                        {"Login": 10, "Deal": 104, "Time": start - 1, "Action": DEAL_CREDIT, "Profit": 5000}]

            def UserAccountGet(self, login):
                self.account_calls += 1
                return {"Equity": 888888}

        return FakeAPI()

    def test_report_dedup_scope_and_snapshot_flow_separation(self):
        now = datetime(2026, 10, 3, tzinfo=timezone.utc)
        api = self._fake_api()
        report = build_report(api, ["selected", "selected"], now.date() - timedelta(days=2),
                              now.date() - timedelta(days=1), now.date() - timedelta(days=1),
                              now.date() - timedelta(days=1), now=now)
        row = report["accounts"].iloc[0]
        self.assertEqual(row["Deposit"], 51000)
        self.assertEqual(row["Credit In"], 0)
        self.assertEqual(row["Credit Out"], 0)
        self.assertAlmostEqual(row["Net PnL"], 1873.92)
        self.assertEqual(row["B-Book Result"], "BROKER LOSS")
        self.assertEqual(api.account_calls, 0)
        self.assertEqual(api.groups_requested, ["selected"])
        self.assertEqual(len(report["audit"]), 3)
        total = aggregate_summary(report["accounts"]).iloc[0]
        self.assertAlmostEqual(total["Net PnL"], row["Net PnL"])

    def test_missing_history_never_uses_live_account(self):
        now = datetime(2026, 10, 3, tzinfo=timezone.utc)
        api = self._fake_api(missing_opening=True)
        report = build_report(api, ["selected"], now.date() - timedelta(days=2),
                              now.date() - timedelta(days=1), now.date() - timedelta(days=1),
                              now.date() - timedelta(days=1), allow_live=True, now=now)
        self.assertEqual(api.account_calls, 0)
        self.assertIsNone(_to_float(report["accounts"].iloc[0]["Opening Equity"]))
        self.assertEqual(report["accounts"].iloc[0]["B-Book Result"], "UNAVAILABLE")
        self.assertTrue(any("Opening equity missing" in w for w in report["warnings"]))

    def test_failed_history_does_not_become_zero_cash_flow(self):
        now = datetime(2026, 10, 3, tzinfo=timezone.utc)
        api = self._fake_api(fail_deals=True)
        report = build_report(api, ["selected"], now.date() - timedelta(days=2),
                              now.date() - timedelta(days=1), now.date() - timedelta(days=1),
                              now.date() - timedelta(days=1), now=now)
        self.assertIsNone(_to_float(report["accounts"].iloc[0]["Deposit"]))
        self.assertEqual(report["accounts"].iloc[0]["B-Book Result"], "UNAVAILABLE")
        self.assertTrue(any("History access denied" in w for w in report["warnings"]))

    def test_output_container_compatibility(self):
        from unittest.mock import patch
        from types import SimpleNamespace

        class Array:
            def Total(self):
                return 1

            def Next(self, index):
                return {"Login": 42}

        class API:
            def UserGetByGroup(self, group, container):
                return 0

        with patch.dict(globals(), {"MT5Manager": SimpleNamespace(UserArray=Array)}):
            self.assertEqual(request_users_by_group(API(), "test"), ([{"Login": 42}], None))

    def test_exact_b_book_signs(self):
        self.assertEqual(b_book_result(-0.0000000001), "BROKER PROFIT")
        self.assertEqual(b_book_result(0.0000000001), "BROKER LOSS")

    def test_currency_totals_remain_separate(self):
        rows = []
        for group, currency in [("a", "USD"), ("b", "EUR"), ("c", "Unknown"), ("d", "Unknown")]:
            row = {key: 0.0 for key in SOURCE_COLUMNS}
            row.update({"Currency": currency, "Group": group, "Closing Equity": 10, "Data Quality": "Complete"})
            rows.append(row)
        totals = aggregate_summary(pd.DataFrame(rows))
        self.assertEqual(len(totals), 4)
        self.assertEqual(totals["Closing Equity"].tolist(), [10, 10, 10, 10])

    def test_empty_history_not_found_is_zero_flow_not_failure(self):
        from unittest.mock import patch
        from types import SimpleNamespace
        now = datetime(2026, 10, 3, tzinfo=timezone.utc)
        api = self._fake_api()
        api.DealRequestByGroup = lambda *args: False
        with patch.dict(globals(), {"MT5Manager": SimpleNamespace(LastError=lambda: (-1, 13, "Not found"))}):
            report = build_report(api, ["selected"], now.date() - timedelta(days=2),
                                  now.date() - timedelta(days=1), now.date() - timedelta(days=1),
                                  now.date() - timedelta(days=1), now=now)
            self.assertEqual(report["accounts"].iloc[0]["Deposit"], 0)
            self.assertEqual(report["accounts"].iloc[0]["Credit In"], 0)
            self.assertFalse(any("transaction data unavailable" in w for w in report["warnings"]))
        with patch.dict(globals(), {"MT5Manager": SimpleNamespace(LastError=lambda: (-1, 8, "Permissions"))}):
            data, error = _response_to_data(False, "history", allow_empty=True)
            self.assertIsNone(data)
            self.assertIn("Permissions", error)

    def test_historical_group_change_keeps_valid_equity(self):
        now = datetime(2026, 10, 3, tzinfo=timezone.utc)
        api = self._fake_api()
        original = api.DailyRequestByGroup
        api.DailyRequestByGroup = lambda group, start, end: [dict(row, Group="previous-group") for row in original(group, start, end)]
        report = build_report(api, ["selected"], now.date() - timedelta(days=2),
                              now.date() - timedelta(days=1), now.date() - timedelta(days=1),
                              now.date() - timedelta(days=1), now=now)
        row = report["accounts"].iloc[0]
        self.assertAlmostEqual(row["Net PnL"], 1873.92)
        self.assertEqual(row["Group"], "selected")
        self.assertEqual(row["Opening Group"], "previous-group")

    def test_users_created_after_period_do_not_poison_history(self):
        now = datetime(2026, 10, 3, tzinfo=timezone.utc)
        api = self._fake_api()
        original = api.UserGetByGroup
        api.UserGetByGroup = lambda group: (0, [*original(group)[1],
            {"Login": 20, "Group": group, "Registration": int(now.timestamp())}], "")
        report = build_report(api, ["selected"], now.date() - timedelta(days=2),
                              now.date() - timedelta(days=1), now.date() - timedelta(days=1),
                              now.date() - timedelta(days=1), now=now)
        self.assertEqual(report["accounts"]["Login"].tolist(), [10])
        self.assertEqual(report["excluded_new_accounts"], 1)
        self.assertAlmostEqual(aggregate_summary(report["accounts"]).iloc[0]["Net PnL"], 1873.92)

    def test_registration_proves_zero_before_creation(self):
        now = datetime(2026, 10, 3, tzinfo=timezone.utc)
        api = self._fake_api(missing_opening=True)
        api.UserGetByGroup = lambda group: [{"Login": 10, "Group": group,
                                            "Registration": int((now - timedelta(days=1)).timestamp())}]
        report = build_report(api, ["selected"], now.date() - timedelta(days=2),
                              now.date() - timedelta(days=1), now.date() - timedelta(days=1),
                              now.date() - timedelta(days=1), now=now)
        self.assertEqual(report["accounts"].iloc[0]["Opening Equity"], 0)
        self.assertTrue(report["accounts"].iloc[0]["Opening Source"].startswith("Not yet registered"))
        self.assertEqual(api.account_calls, 0)

    def test_partial_subtotals_and_coherent_complete_account_pnl(self):
        rows = []
        for closing, opening in [(100, 0), (200, None)]:
            row = {key: 0.0 for key in SOURCE_COLUMNS}
            row.update({"Closing Equity": closing, "Opening Equity": opening,
                        "Currency": "USD", "Group": "selected", "Data Quality": "Complete" if opening is not None else "Missing opening equity"})
            rows.append(row)
        frame = pd.DataFrame(rows)
        total = aggregate_summary(frame).iloc[0]
        self.assertEqual(total["Closing Equity"], 300)
        self.assertEqual(total["Opening Equity"], 0)
        self.assertEqual(total["Missing Opening Equity"], 1)
        self.assertIsNone(total["Net PnL"])
        available = aggregate_summary(frame, complete_only=True).iloc[0]
        self.assertEqual(available["Net PnL"], 100)
        self.assertEqual(available["Accounts"], 1)
        self.assertEqual(available["Excluded Accounts"], 1)

    def test_correction_review_preserves_unaffected_flows(self):
        now = datetime(2026, 10, 3, tzinfo=timezone.utc)
        api = self._fake_api()
        original = api.DealRequestByGroup
        api.DealRequestByGroup = lambda group, start, end: [*original(group, start, end),
            {"Login": 10, "Deal": 105, "Time": start, "Action": 5, "Profit": -100}]
        report = build_report(api, ["selected"], now.date() - timedelta(days=2),
                              now.date() - timedelta(days=1), now.date() - timedelta(days=1),
                              now.date() - timedelta(days=1), now=now)
        row = report["accounts"].iloc[0]
        self.assertEqual(row["Deposit"], 51000)
        self.assertEqual(row["Withdrawal"], 20000)
        self.assertIsNone(_to_float(row["Additional"]))
        self.assertEqual(row["B-Book Result"], "UNAVAILABLE")

    def test_explicit_and_zero_corrections_do_not_block_pnl(self):
        now = datetime(2026, 10, 3, tzinfo=timezone.utc)
        for amount, comment, additional, credit_out in [
            (0, "", 200, 0), (-100, "bonus reversal", 100, 0),
            (100, "additional adjustment", 300, 0), (-100, "credit correction", 200, 100),
        ]:
            with self.subTest(amount=amount, comment=comment):
                api = self._fake_api()
                original = api.DealRequestByGroup
                api.DealRequestByGroup = lambda group, start, end: [*original(group, start, end),
                    {"Login": 10, "Deal": 105, "Time": start, "Action": DEAL_CORRECTION,
                     "Profit": amount, "Comment": comment}]
                report = build_report(api, ["selected"], now.date()-timedelta(days=2),
                    now.date()-timedelta(days=1), now.date()-timedelta(days=1),
                    now.date()-timedelta(days=1), now=now)
                row = report["accounts"].iloc[0]
                self.assertEqual(row["Additional"], additional)
                self.assertEqual(row["Credit Out"], credit_out)
                self.assertIsNotNone(_to_float(row["Net PnL"]))
                self.assertTrue(source_gaps(report["accounts"]).empty)
                self.assertAlmostEqual(row["Net PnL"], 1873.92 + 200 - additional + credit_out)
        with self.assertRaises(ValueError):
            classify_balance_transaction({"Action": DEAL_CORRECTION, "Profit": 100, "Comment": "credit and bonus correction"})

    def test_commission_swap_signs_and_no_double_counting(self):
        views = pnl_views(-15, -10, -5)
        self.assertEqual(views["Client PnL"], -15)
        self.assertEqual(views["Broker PnL"], 15)
        self.assertEqual(views["Broker Commission"], 10)
        self.assertEqual(views["Broker Swap"], 5)
        self.assertEqual(views["Client PnL Before Posted Charges"], 0)
        self.assertEqual(pnl_views(15, 10, 5)["Broker PnL"], -15)
        self.assertEqual(deal_charges({"Action": 7, "Profit": -7, "Commission": -7})["Client Commission"], -7)
        swap = {"Action": DEAL_BALANCE, "Profit": -5, "Comment": "swap charge"}
        self.assertEqual(classify_balance_transaction(swap), (None, 0))
        self.assertEqual(deal_charges(swap)["Client Swap"], -5)

    def test_charge_postings_and_duplicates_in_report(self):
        now = datetime(2026, 10, 3, tzinfo=timezone.utc)
        api = self._fake_api()
        api.DailyRequestByGroup = lambda group, start, end: [{"Login": 10, "Group": group, "Datetime": end,
            "ProfitEquity": 1000 if datetime.fromtimestamp(start, timezone.utc).day == 1 else 975, "Currency": "USD"}]
        def deals(group, start, end):
            trade = {"Login": 10, "Deal": 11, "Time": start, "Action": 0, "Entry": 0, "Profit": 0, "Commission": -10, "Storage": -5}
            return [trade, dict(trade), {"Login": 10, "Deal": 12, "Time": start, "Action": 7, "Profit": -7, "Commission": -7},
                    {"Login": 10, "Deal": 13, "Time": start, "Action": 2, "Profit": -3, "Comment": "swap charge"}]
        api.DealRequestByGroup = deals
        report = build_report(api, ["selected"], now.date()-timedelta(days=2), now.date()-timedelta(days=1),
                              now.date()-timedelta(days=1), now.date()-timedelta(days=1), now=now)
        row = report["accounts"].iloc[0]
        self.assertEqual(row["Client Commission"], -17)
        self.assertEqual(row["Client Swap"], -8)
        self.assertEqual(row["Withdrawal"], 0)
        self.assertEqual(row["Client PnL"], -25)
        self.assertEqual(row["Broker PnL"], 25)
        self.assertEqual(row["Client PnL Before Posted Charges"], 0)
        self.assertEqual(aggregate_summary(report["accounts"]).iloc[0]["Broker PnL"], 25)

    def test_login_scope_uses_targeted_requests_and_filters_unexpected_rows(self):
        now = datetime(2026, 10, 3, tzinfo=timezone.utc)
        api = self._fake_api()
        api.UserRequest = lambda login: {"Login": login, "Group": "selected", "Name": "Client"}
        group_daily, group_deals = api.DailyRequestByGroup, api.DealRequestByGroup
        calls = []
        def daily(logins, start, end):
            calls.append(("Daily", tuple(logins)))
            return [*group_daily("selected", start, end), {"Login": 99, "Group": "selected", "Datetime": end, "ProfitEquity": 999999}]
        def deals(logins, start, end):
            calls.append(("Deal", tuple(logins)))
            return [*group_deals("selected", start, end), {"Login": 99, "Deal": 999, "Time": start, "Action": 2, "Profit": 999999}]
        api.DailyRequestByLogins, api.DealRequestByLogins = daily, deals
        api.DailyRequestByGroup = api.DealRequestByGroup = lambda *args: self.fail("Login scope must use targeted requests")
        report = build_report(api, ["selected", "unrelated"], now.date()-timedelta(days=2), now.date()-timedelta(days=1),
                              now.date()-timedelta(days=1), now.date()-timedelta(days=1), now=now, selected_logins=[10])
        self.assertEqual(report["accounts"]["Login"].tolist(), [10])
        self.assertEqual(report["groups"], ["selected"])
        self.assertEqual(report["logins"], [10])
        self.assertTrue(all(logins == (10,) for _, logins in calls))
        self.assertAlmostEqual(report["accounts"].iloc[0]["Net PnL"], 1873.92)
        with self.assertRaises(ValueError):
            resolve_login_scope(api, [10], allowed_groups={"other"})

    def test_login_parser_and_group_matching(self):
        self.assertEqual(parse_logins("10, 20\n10;30"), [10, 20, 30])
        for text in ["0", "10,x", "-10", "10.5"]:
            with self.assertRaises(ValueError):
                parse_logins(text)
        self.assertEqual(filter_groups(["real\\B\\one", "demo\\two", "managers\\admin"], "REAL\\B\\*"), ["real\\B\\one"])
        groups = ["real\\[EWP]\\PRO\\one", "real\\[EWP]\\PRO\\two", "demo\\other"]
        self.assertEqual(filter_groups(groups, "real\\[EWP]*"), groups[:2])
        self.assertEqual(filter_groups(groups, "[EWP]"), groups[:2])

    def test_group_loading_falls_back_to_native_enumeration(self):
        class API:
            def GroupRequestArray(self, *args):
                return []

            def GroupTotal(self):
                return 2

            def GroupNext(self, index):
                return {"Group": ["real\\one", "real\\two"][index]}

        self.assertEqual(request_groups(API()), (["real\\one", "real\\two"], None))

    def test_bulk_account_resolution_batches_all_selected_logins(self):
        class API:
            calls = []

            def UserRequestByLogins(self, logins):
                self.calls.append(len(logins))
                return [{"Login": login, "Group": "selected"} for login in logins]

            def UserRequest(self, login):
                raise AssertionError("Bulk resolution must not request accounts individually")

        api = API()
        users = resolve_login_scope(api, range(1, 3020), {"selected"})
        self.assertEqual(len(users), 3019)
        self.assertEqual(api.calls, [500, 500, 500, 500, 500, 500, 19])
        with self.assertRaises(ValueError):
            resolve_login_scope(api, [1], {"other"})
