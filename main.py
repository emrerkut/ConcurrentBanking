import json
from multiprocessing import Process, Manager, Lock, Value


def process_transaction(transaction_id, transaction, accounts, lock, transaction_log):
    t_type = transaction['type']
    from_acc = transaction['from_account']
    to_acc = transaction['to_account']
    amount = transaction['amount']

    if t_type == 'deposit':
        with lock:
            accounts[from_acc].value += amount
            transaction_log.put(f"Transaction {transaction_id}: Deposit {amount} to Account {from_acc} (Success)")
        return 0

    elif t_type == 'withdraw':
        with lock:
            if accounts[from_acc].value >= amount:
                accounts[from_acc].value -= amount
                transaction_log.put(f"Transaction {transaction_id}: Withdraw {amount} from Account {from_acc} (Success)")
                return 0
            else:
                transaction_log.put(f"Transaction {transaction_id}: Withdraw {amount} from Account {from_acc} (Failed)")
                return -1

    elif t_type == 'transfer':
        # Deadlock önleme için küçük hesap numarasını önce ele alıyoruz
        first = min(from_acc, to_acc)
        second = max(from_acc, to_acc)

        with lock:
            if accounts[from_acc].value >= amount:
                accounts[from_acc].value -= amount
                accounts[to_acc].value += amount
                transaction_log.put(f"Transaction {transaction_id}: Transfer {amount} from Account {from_acc} to Account {to_acc} (Success)")
                return 0
            else:
                transaction_log.put(f"Transaction {transaction_id}: Transfer {amount} from Account {from_acc} to Account {to_acc} (Failed)")
                return -1


def main():
    with open('accounts.json', 'r') as f:
        account_data = json.load(f)

    manager = Manager()
    transaction_log = manager.Queue()
    lock = Lock()

    accounts = {}
    for acc in account_data:
        accounts[acc['account_number']] = Value('i', acc['balance'])

    with open('transactions.txt', 'r') as f:
        transactions_raw = f.readlines()

    transactions = []
    for line in transactions_raw:
        line = line.strip()
        if not line:
            continue
        parts = line.split()
        t_type = parts[0].lower()
        from_acc = int(parts[1])
        to_acc = int(parts[2])
        amount = int(parts[3])
        transactions.append({
            'type': t_type,
            'from_account': from_acc,
            'to_account': to_acc,
            'amount': amount
        })

    for i, transaction in enumerate(transactions):
        p = Process(target=process_transaction, args=(i, transaction, accounts, lock, transaction_log))
        p.start()
        p.join()

        if p.exitcode == -1:
            print(f"Transaction {i} failed, retrying once...")
            p_retry = Process(target=process_transaction, args=(i, transaction, accounts, lock, transaction_log))
            p_retry.start()
            p_retry.join()

    print("Final account balances:")
    for acc_num in sorted(accounts.keys()):
        print(f"Account {acc_num}: {accounts[acc_num].value}")

    print("\nTransaction Log:")
    while not transaction_log.empty():
        print(transaction_log.get())


if __name__ == '__main__':
    main()
