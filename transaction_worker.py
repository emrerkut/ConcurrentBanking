import sys
import multiprocessing

def process_transaction(transaction, accounts, lock, log_queue):
    parts = transaction.strip().split()
    t_type = parts[0]
    acc_from = int(parts[1])
    acc_to = int(parts[2]) if parts[2] != '-' else None
    amount = int(parts[3])

    success = False
    with lock:
        if t_type == "Deposit":
            accounts[acc_from].value += amount
            success = True
            log_queue.put(f"Deposit {amount} to Account {acc_from} (Success)")

        elif t_type == "Withdraw":
            if accounts[acc_from].value >= amount:
                accounts[acc_from].value -= amount
                success = True
                log_queue.put(f"Withdraw {amount} from Account {acc_from} (Success)")
            else:
                log_queue.put(f"Withdraw {amount} from Account {acc_from} (Failed)")

        elif t_type == "Transfer":
            acc_min = min(acc_from, acc_to)
            acc_max = max(acc_from, acc_to)
            if accounts[acc_from].value >= amount:
                accounts[acc_from].value -= amount
                accounts[acc_to].value += amount
                success = True
                log_queue.put(f"Transfer {amount} from Account {acc_from} to Account {acc_to} (Success)")
            else:
                log_queue.put(f"Transfer {amount} from Account {acc_from} to Account {acc_to} (Failed)")

    return 0 if success else -1
