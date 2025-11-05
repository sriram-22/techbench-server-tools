Django Multi-Server Deployment ScriptThis Python script uses paramiko to automate the process of restarting multiple Django applications running on different remote servers. It's designed to help manage a microservice architecture where each service needs to be stopped (if running) and restarted.FeaturesConnects to multiple servers defined in a list.Kills existing Django runserver processes to prevent port conflicts.Navigates to the correct project directory for each service.Activates the project's Python virtual environment.Starts Django servers and other management commands (like consumers) in the background using nohup.Prints the status of running processes after execution for verification.PrerequisitesPython 3 installed on your local machine.SSH access (with password or key) to all target servers.The remote servers must have lsof, pkill, and bash available.InstallationSave the script as deploy.py.It's highly recommended to use a Python virtual environment locally:python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
Install the required Python package:pip install -r requirements.txt
ConfigurationAll server configurations are stored in the servers list at the top of the deploy.py script. You must edit this list to match your environment.Each server is a dictionary with the following keys:"host": The IP address or hostname of the server."user": The username for SSH login."password": The password for SSH login. (See security warning below)."path": The absolute path to the Django project directory on the remote server."venv": The absolute path to the activate script of the project's virtual environment."commands": A list of shell commands to execute in order.Example Configuration:servers = [
    {
        "host": "192.168.100.240",
        "user": "vm1",
        "password": "vm1",
        "path": "/home/vm1/apigateway/techbench_gaitway_main",
        "venv": "/home/vm1/apigateway/.venv/bin/activate",
        "commands": [
            "pkill -f 'manage.py runserver' || true",
            "lsof -t -i:8000 | xargs -r kill",
            "nohup python manage.py runserver 0.0.0.0:8000 &",
            "nohup python manage.py start_chat_comsumer &",
        ]
    },
    # ... other servers
]
⚠️ Security WarningThis script stores SSH passwords in plain text. This is highly insecure and not recommended for production environments.Recommendation: Set up SSH key-based authentication on your servers. Then, modify the run_remote_commands function in the script to use your private key file instead of a password.# In run_remote_commands function, change this:
ssh.connect(
    hostname=server['host'],
    username=server['user'],
    password=server['password']
)

# To this (and remove 'password' from your config):
ssh.connect(
    hostname=server['host'],
    username=server['user'],
    key_filename="/path/to/your/id_rsa"  # e.g., ~/.ssh/id_rsa
)
How to RunOnce you have configured the servers list and installed the requirements, simply run the script:python deploy.py
Example OutputThe script will print its progress for each server, including connection status, commands being run, and any output or errors. At the end of each server's run, it will list the currently running Django processes.🔗 Connecting to 192.168.100.240...
✅ Connected to 192.168.100.240
🚀 Running: pkill -f 'manage.py runserver' || true
🟢 Output:
✅ Command completed successfully.

🚀 Running: lsof -t -i:8000 | xargs -r kill
🟢 Output:
✅ Command completed successfully.

🚀 Running: nohup python manage.py runserver 0.0.0.0:8000 &
✅ Server started in background.

...

📊 Current Django processes on 192.168.100.240:
======================================================================
vm1      12345  0.1  0.5 123456 78910 ?        S    11:22   0:01 python manage.py runserver 0.0.0.0:8000
======================================================================
📈 Total processes found: 1

🏁 Completed 192.168.100.240
------------------------------------------------------------
