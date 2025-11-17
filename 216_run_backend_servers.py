import paramiko
import time

# lsof -t -i:8000 | xargs -r kill      # polite SIGTERM
# lsof -t -i:8000 | xargs -r kill -9   # forceful SIGKILL if still running

servers = [
    #start kafka
    # {
    #     "host": "192.168.100.219",
    #     "user": "user",
    #     "password": "123@hsr",
    #     "path": "/home/user/Documents/kafka",
    #     "venv": "/home/user/Servers/Conflict_management/cm-venv/bin/activate",
    #     "commands": [
    #         # "pkill -f 'manage.py runserver' || true",
    #         # "nohup python manage.py bulk_upload",
    #         "docker compose down",
    #         "docker compose up -d"
    #     ]
    # },
    {
        "host": "192.168.100.216",
        "user": "user",
        "password": "123@hsr",
        "path": "/home/user/thinsil/techbench_gaitway_main",
        "venv": "/home/user/thinsil/venv/bin/activate",
        "commands": [
            "pkill -f 'manage.py runserver' || true",
            "lsof -t -i:8000 | xargs -r kill",
            "nohup python manage.py runserver 0.0.0.0:8000 &",
            "nohup python manage.py bulk_upload",
            "nohup python manage.py start_chat_consumer &",
        ]
    },
    {
        "host": "192.168.100.217",
        "user": "user",
        "password": "123@hsr",
        "path": "/home/user/Desktop/purchase_order_techbench",
        "venv": "/home/user/Desktop/purchase_order_techbench/myenv/bin/activate",
        "commands": [
            "pkill -f 'manage.py runserver' || true",
            "lsof -t -i:8000 | xargs -r kill",
            "nohup python manage.py runserver 0.0.0.0:8000 &",
            # "nohup python manage.py bulk_upload",
        ]
    },
    {
        "host": "192.168.100.218",
        "user": "user",
        "password": "123@hsr",
        "path": "/home/user/Desktop/Interview/techbench_interview",
        "venv": "/home/user/Desktop/Interview/techbench_interview/venv/bin/activate",
        "commands": [
            "pkill -f 'manage.py runserver' || true",
            "lsof -t -i:8000 | xargs -r kill",
            "nohup python manage.py runserver 0.0.0.0:8000 &",
            # "nohup python manage.py bulk_upload",
        ]
    },
    {
        "host": "192.168.100.219",
        "user": "user",
        "password": "123@hsr",
        "path": "/home/user/Servers/Conflict_management/conflict-management",
        "venv": "/home/user/Servers/Conflict_management/cm-venv/bin/activate",
        "commands": [
            "pkill -f 'manage.py runserver' || true",
            "lsof -t -i:8000 | xargs -r kill",
            "nohup python manage.py runserver 0.0.0.0:8000 &",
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
        if "venv" in server and server["venv"] is not None and server["venv"] != "":
            base_cmd = f"cd {server['path']} && source {server['venv']} && "
        else:
            base_cmd = f"cd {server['path']} && "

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