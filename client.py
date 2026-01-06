#!/usr/bin/env python3
"""Lab 2 Starter Client (standard library only)."""

from urllib import request, parse
import argparse
import json
import sys
import time

def http_post_json(url: str, payload: dict, timeout_s: float = 5.0):
    """POST JSON and return (status_code, json_body)."""
    data = json.dumps(payload).encode("utf-8")
    req = request.Request(url, data=data, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with request.urlopen(req, timeout=timeout_s) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        return 500, {"error": str(e), "ok": False}

def http_get_json(url: str, timeout_s: float = 5.0):
    """GET and return (status_code, json_body)."""
    try:
        with request.urlopen(url, timeout=timeout_s) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except Exception as e:
        return 500, {"error": str(e), "ok": False}

def put_concurrent(node1: str, node2: str, key: str, value1: str, value2: str):
    """Simulate concurrent PUT operations (Scenario B)."""
    import threading
    
    def put_to_node(node_url, key, value, result_list, index):
        print(f"Putting {key}={value} to {node_url}")
        status, obj = http_post_json(node_url + "/put", {"key": key, "value": value})
        result_list[index] = (status, obj)
        print(f"Result from {node_url}: status={status}")
    
    results = [None, None]
    thread1 = threading.Thread(target=put_to_node, args=(node1, key, value1, results, 0))
    thread2 = threading.Thread(target=put_to_node, args=(node2, key, value2, results, 1))
    
    print("Starting concurrent PUT operations...")
    thread1.start()
    thread2.start()
    
    thread1.join()
    thread2.join()
    
    print("\n=== Concurrent Write Results ===")
    for i, (node_url, value) in enumerate([(node1, value1), (node2, value2)]):
        status, obj = results[i]
        print(f"Node: {node_url}")
        print(f"  Value attempted: {value}")
        print(f"  Status: {status}")
        print(f"  Response: {json.dumps(obj, indent=2)}")
        print()

def test_scenario_a(node_a: str, node_b: str, node_c: str):
    """Test Scenario A: Delay/Reorder."""
    print("\n" + "="*60)
    print("SCENARIO A: Delay/Reorder (A -> C delayed by 5 seconds)")
    print("="*60)
    
    # Очищаем предыдущие значения
    http_post_json(node_a + "/put", {"key": "test_delay", "value": "initial"})
    time.sleep(2)
    
    print("1. PUT test_delay='from_A' on Node A (will be delayed to C)")
    status, resp = http_post_json(node_a + "/put", {"key": "test_delay", "value": "from_A"})
    print(f"   Response: {json.dumps(resp, indent=2)}")
    
    print("\n2. Immediate check (after 1 second):")
    print("   Node B should have value (no delay):")
    _, resp_b = http_get_json(node_b + "/get?key=test_delay")
    print(f"   Node B: {json.dumps(resp_b, indent=2)}")
    
    print("\n   Node C should NOT have new value yet (delayed):")
    _, resp_c = http_get_json(node_c + "/get?key=test_delay")
    print(f"   Node C: {json.dumps(resp_c, indent=2)}")
    
    print("\n3. Wait for delay to pass (6 seconds)...")
    time.sleep(6)
    
    print("\n4. Check Node C again (should now have value):")
    _, resp_c = http_get_json(node_c + "/get?key=test_delay")
    print(f"   Node C: {json.dumps(resp_c, indent=2)}")
    
    print("\n5. Final status on all nodes:")
    for name, url in [("A", node_a), ("B", node_b), ("C", node_c)]:
        _, status = http_get_json(url + "/status")
        print(f"\nNode {name}:")
        print(f"  Lamport: {status.get('lamport', 'N/A')}")
        print(f"  Store: {json.dumps(status.get('store', {}), indent=2)}")

def test_scenario_b(node_a: str, node_b: str, node_c: str):
    """Test Scenario B: Concurrent Writes."""
    print("\n" + "="*60)
    print("SCENARIO B: Concurrent Writes to same key")
    print("="*60)
    
    # Очищаем предыдущие значения
    http_post_json(node_a + "/put", {"key": "concurrent_key", "value": "initial"})
    time.sleep(3)
    
    print("Initial value on all nodes:")
    for name, url in [("A", node_a), ("B", node_b), ("C", node_c)]:
        _, resp = http_get_json(url + "/get?key=concurrent_key")
        print(f"  Node {name}: {json.dumps(resp, indent=2)}")
    
    print("\nSimulating concurrent PUT operations:")
    print("  Node A: PUT concurrent_key = 'from_A'")
    print("  Node B: PUT concurrent_key = 'from_B'")
    print("  Starting nearly simultaneously...\n")
    
    # Запускаем "одновременные" запросы
    put_concurrent(node_a, node_b, "concurrent_key", "from_A", "from_B")
    
    print("\nWaiting for replication (5 seconds)...")
    time.sleep(5)
    
    print("\nFinal values (should converge to same value - last writer wins):")
    for name, url in [("A", node_a), ("B", node_b), ("C", node_c)]:
        _, resp = http_get_json(url + "/get?key=concurrent_key")
        print(f"\nNode {name}:")
        print(f"  {json.dumps(resp, indent=2)}")
        if resp.get('ok'):
            print(f"  Value: {resp.get('value')}, Timestamp: {resp.get('ts')}, Origin: {resp.get('origin')}")

def test_scenario_c(node_a: str, node_b: str, node_c: str):
    """Test Scenario C: Temporary Outage."""
    print("\n" + "="*60)
    print("SCENARIO C: Temporary Outage of Node C")
    print("="*60)
    
    print("1. Initial state - all nodes running")
    _, status_c = http_get_json(node_c + "/status")
    print(f"   Node C initial store: {json.dumps(status_c.get('store', {}), indent=2)}")
    
    print("\n2. Simulating Node C outage (stop the node process manually)")
    print("   In real scenario: kill the process on Node C with Ctrl+C")
    input("   Press Enter after stopping Node C...")
    
    print("\n3. Perform updates on A and B while C is offline:")
    print("   PUT outage_key1='from_A_while_C_down' on Node A")
    status, resp = http_post_json(node_a + "/put", {"key": "outage_key1", "value": "from_A_while_C_down"})
    print(f"   Response: {json.dumps(resp, indent=2)}")
    
    time.sleep(1)
    
    print("\n   PUT outage_key2='from_B_while_C_down' on Node B")
    status, resp = http_post_json(node_b + "/put", {"key": "outage_key2", "value": "from_B_while_C_down"})
    print(f"   Response: {json.dumps(resp, indent=2)}")
    
    print("\n4. Check A and B have updates:")
    for name, url in [("A", node_a), ("B", node_b)]:
        _, status = http_get_json(url + "/status")
        print(f"\n   Node {name}:")
        store = status.get('store', {})
        print(f"   Store keys: {list(store.keys())}")
        for key in ["outage_key1", "outage_key2"]:
            if key in store:
                print(f"   {key}: {store[key]}")
    
    print("\n5. Restart Node C (manually start: python3 node.py --id C ...)")
    input("   Press Enter after restarting Node C...")
    
    print("\n6. Waiting for Node C to synchronize (10 seconds)...")
    time.sleep(10)
    
    print("\n7. Check Node C eventually converges:")
    _, status_c = http_get_json(node_c + "/status")
    print(f"   Node C store: {json.dumps(status_c.get('store', {}), indent=2)}")
    
    # Проверяем конкретные ключи
    print("\n8. Verify specific keys on Node C:")
    for key in ["outage_key1", "outage_key2"]:
        _, resp = http_get_json(node_c + f"/get?key={key}")
        if resp.get('ok'):
            print(f"   {key}: ✓ Found - {resp.get('value')} (ts: {resp.get('ts')}, origin: {resp.get('origin')})")
        else:
            print(f"   {key}: ✗ Not found - {resp.get('error', 'Unknown error')}")

def main():
    ap = argparse.ArgumentParser(description="Distributed KV Store Client")
    ap.add_argument("--node", help="Base URL, e.g. http://10.0.1.12:8000")
    ap.add_argument("cmd", choices=["put", "get", "status", "history", "scenario-a", "scenario-b", "scenario-c"])
    ap.add_argument("key", nargs="?")
    ap.add_argument("value", nargs="?")
    args = ap.parse_args()

    # Для сценариев требуются URL всех узлов
    if args.cmd in ["scenario-a", "scenario-b", "scenario-c"]:
        # Запрашиваем URL узлов если не переданы как аргументы
        node_a = input("Enter Node A URL (http://IP:8000): ").strip()
        node_b = input("Enter Node B URL (http://IP:8001): ").strip()
        node_c = input("Enter Node C URL (http://IP:8002): ").strip()
        
        if args.cmd == "scenario-a":
            test_scenario_a(node_a, node_b, node_c)
        elif args.cmd == "scenario-b":
            test_scenario_b(node_a, node_b, node_c)
        elif args.cmd == "scenario-c":
            test_scenario_c(node_a, node_b, node_c)
        return

    # Стандартные команды требуют --node
    if not args.node:
        print("Error: --node required for put/get/status/history commands")
        sys.exit(2)
    
    base = args.node.rstrip("/")

    if args.cmd == "put":
        if args.key is None or args.value is None:
            print("put requires key and value")
            sys.exit(2)
        status, obj = http_post_json(base + "/put", {"key": args.key, "value": args.value})
        print(f"Status: {status}")
        print(json.dumps(obj, indent=2))
        return

    if args.cmd == "get":
        if args.key is None:
            print("get requires key")
            sys.exit(2)
        url = base + "/get?" + parse.urlencode({"key": args.key})
        status, obj = http_get_json(url)
        print(f"Status: {status}")
        print(json.dumps(obj, indent=2))
        return

    if args.cmd == "status":
        status, obj = http_get_json(base + "/status")
        print(f"Status: {status}")
        print(json.dumps(obj, indent=2))
        return
    
    if args.cmd == "history":
        status, obj = http_get_json(base + "/history")
        print(f"Status: {status}")
        print(json.dumps(obj, indent=2))
        return


if __name__ == "__main__":
    main()