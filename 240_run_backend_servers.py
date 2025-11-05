import paramiko
import time


# lsof -t -i:8000 | xargs -r kill      # polite SIGTERM
# lsof -t -i:8000 | xargs -r kill -9   # forceful SIGKILL if still running

servers = [
    # gaitway
    {
        "host": "192.168.100.240",
        "user": "vm1",
        "password": "vm1",
        "path": "/home/vm1/apigateway/techbench_gaitway_main",
        "venv": "/home/vm1/apigateway/.venv/bin/activate",
        "commands": [
            "pkill -f 'manage.py runserver' || true",
            "lsof -t -i:8000 | xargs -r kill",
            "lsof -t -i:8001 | xargs -r kill",
            "nohup python manage.py runserver 0.0.0.0:8000 &",
            "nohup python manage.py runserver 0.0.0.0:8001 &",
            "nohup python manage.py start_chat_comsumer &",
            # "nohup python manage.py bulk_upload",
        ]
    },
    # purchase order and invoice
    {
        "host": "192.168.100.214",
        "user": "user",
        "password": "123@hsr",
        "path": "/home/user/thinsil/techbench_purchase_order/purchase_order_techbench",
        "venv": "/home/user/thinsil/venv/bin/activate",
        "commands": [
            "pkill -f 'manage.py runserver' || true",
            "lsof -t -i:8000 | xargs -r kill",
            "nohup python manage.py runserver 0.0.0.0:8000 &",
            # "nohup python manage.py bulk_upload",
        ]
    },
    # conflict management
    {
        "host": "192.168.100.214",
        "user": "user",
        "password": "123@hsr",
        "path": "/home/user/thinsil/conflict-management",
        "venv": "/home/user/thinsil/venv/bin/activate",
        "commands": [
            # "pkill -f 'manage.py runserver' || true",
            "lsof -t -i:8001 | xargs -r kill",
            "nohup python manage.py runserver 0.0.0.0:8001 &",
            # "nohup python manage.py bulk_upload",
        ]
    },
    # shortlist interview
    {
        "host": "192.168.100.214",
        "user": "user",
        "password": "123@hsr",
        "path": "/home/user/thinsil/techbench_shortlist_interview",
        "venv": "/home/user/thinsil/venv/bin/activate",
        "commands": [
            # "pkill -f 'manage.py runserver' || true",
            "lsof -t -i:8002 | xargs -r kill",
            "nohup python manage.py runserver 0.0.0.0:8002 &",
            # "nohup python manage.py bulk_upload",
        ]
    },
]

def run_remote_commands(server):
    print(f"🔗 Connecting to {server['host']}...")
    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    try:
        ssh.connect(
            hostname=server['host'],
            username=server['user'],
            password=server['password']
        )
        print(f"✅ Connected to {server['host']}")

        base_cmd = f"cd {server['path']} && source {server['venv']} && "

        for cmd in server['commands']:
            print(f"🚀 Running: {cmd}")
            full_cmd = base_cmd + cmd
            stdin, stdout, stderr = ssh.exec_command(f"bash -lc '{full_cmd}'")

            if "nohup" not in cmd:
                # Show real-time output
                print("🟢 Output:")
                for line in stdout:
                    print(f"   {line.strip()}")
                
                error = stderr.read().decode().strip()
                if error:
                    print("🔴 Error:\n", error)
                
                exit_status = stdout.channel.recv_exit_status()
                if exit_status == 0:
                    print("✅ Command completed successfully.\n")
                else:
                    print(f"⚠️ Command failed (exit code {exit_status}).\n")

            else:
                print("✅ Server started in background.\n")
                time.sleep(2)

        # Log running processes at the end
        print(f"\n📊 Current Django processes on {server['host']}:")
        print("="*70)
        
        process_cmd = "ps aux | grep -E 'manage.py|python.*runserver' | grep -v grep"
        stdin, stdout, stderr = ssh.exec_command(process_cmd)
        
        processes = stdout.read().decode().strip()
        if processes:
            print(processes)
            
            # Count processes
            process_count = len(processes.split('\n'))
            print(f"\n📈 Total processes found: {process_count}")
        else:
            print("⚠️  No Django processes found running")
        
        print("="*70)

    except Exception as e:
        print(f"❌ Error connecting to {server['host']}: {e}")
    finally:
        ssh.close()


# Run for all servers
for server in servers:
    run_remote_commands(server)
    print(f"🏁 Completed {server['host']}\n{'-'*60}\n")