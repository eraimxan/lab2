#!/usr/bin/env python3
"""Automated test runner for Lab 2 scenarios."""

import subprocess
import time
import json
from urllib import request, parse

def run_command(cmd):
    """Run shell command and return output."""
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    return result.stdout, result.stderr

def test_basic_operations(node_urls):
    """Test basic PUT and GET operations."""
    print("\n" + "="*60)
    print("BASIC OPERATIONS TEST")
    print("="*60)
    
    node_a, node_b, node_c = node_urls
    
    # Test 1: Simple PUT and GET
    print("\n1. PUT key='test' value='hello' on Node A")
    cmd = f'python3 client.py --node {node_a} put test hello'
    out, err = run_command(cmd)
    print(out)
    
    time.sleep(2)
    
    print("\n2. GET key='test' from Node B (should be replicated)")
    cmd = f'python3 client.py --node {node_b} get test'
    out, err = run_command(cmd)
    print(out)
    
    print("\n3. GET key='test' from Node C (should be replicated)")
    cmd = f'python3 client.py --node {node_c} get test'
    out, err = run_command(cmd)
    print(out)
    
    print("\n4. Check status on all nodes")
    for name, url in [("A", node_a), ("B", node_b), ("C", node_c)]:
        cmd = f'python3 client.py --node {url} status'
        out, err = run_command(cmd)
        print(f"\nNode {name}:")
        print(out[:500])  # Первые 500 символов

def main():
    print("Lab 2 - Distributed KV Store Test Runner")
    print("Make sure all 3 nodes are running before starting tests!")
    
    # Получаем URL узлов от пользователя
    print("\nEnter the URLs of your running nodes:")
    node_a = input("Node A (port 8000): ").strip()
    node_b = input("Node B (port 8001): ").strip()
    node_c = input("Node C (port 8002): ").strip()
    
    node_urls = (node_a, node_b, node_c)
    
    while True:
        print("\n" + "="*60)
        print("TEST MENU")
        print("="*60)
        print("1. Test basic operations (PUT/GET/STATUS)")
        print("2. Run Scenario A: Delay/Reorder")
        print("3. Run Scenario B: Concurrent Writes")
        print("4. Run Scenario C: Temporary Outage")
        print("5. Run all scenarios")
        print("6. Exit")
        
        choice = input("\nSelect test (1-6): ").strip()
        
        if choice == "1":
            test_basic_operations(node_urls)
        elif choice == "2":
            print("\nStarting Scenario A test...")
            cmd = f'python3 client.py scenario-a'
            subprocess.run(['python3', 'client.py', 'scenario-a'])
        elif choice == "3":
            print("\nStarting Scenario B test...")
            subprocess.run(['python3', 'client.py', 'scenario-b'])
        elif choice == "4":
            print("\nStarting Scenario C test...")
            subprocess.run(['python3', 'client.py', 'scenario-c'])
        elif choice == "5":
            print("\nRunning all scenarios...")
            test_basic_operations(node_urls)
            input("\nPress Enter to continue to Scenario A...")
            subprocess.run(['python3', 'client.py', 'scenario-a'])
            input("\nPress Enter to continue to Scenario B...")
            subprocess.run(['python3', 'client.py', 'scenario-b'])
            input("\nPress Enter to continue to Scenario C...")
            subprocess.run(['python3', 'client.py', 'scenario-c'])
        elif choice == "6":
            print("Exiting test runner.")
            break
        else:
            print("Invalid choice. Please select 1-6.")

if __name__ == "__main__":
    main()