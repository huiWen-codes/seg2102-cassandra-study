# Stops and starts the Cassandra containers and waits until all three nodes are up
# Used to manage node failures and recovery during the experiment

import time

NODES = ["cass1", "cass2", "cass3"]

# Connect to Docker
def _docker():
    # imported here so manual mode works even without the docker package
    import docker
    return docker.from_env()

# stop a node
# stop = clean shutdown, kill = immediate stop
def stop_node(name, mode="stop"):
    """mode 'stop' = clean shutdown, mode 'kill' = abrupt stop, like a crash."""
    container = _docker().containers.get(name) # find the container by name
    if mode == "kill":
        container.kill()
    else:
        container.stop(timeout=30)

# start a node if it is not already running
def start_node(name):
    container = _docker().containers.get(name)
    container.reload() # refresh container information
    if container.status != "running":
        container.start()

# count how many nodes are currently Up/Normal (UN)
def count_up():
    """Ask a running node how many nodes it sees as UN (Up/Normal)."""
    client = _docker()
    # Check each node until a running node is found
    for name in NODES:
        container = client.containers.get(name)
        container.reload()
        if container.status == "running":
            result = container.exec_run(["nodetool", "status"]) # run nodetool status inside the container
            if result.exit_code == 0:
                text = result.output.decode(errors="ignore")
                # count nodes marked as UN
                return sum(1 for line in text.splitlines() if line.startswith("UN"))
    return 0 # No running node found

# Start all nodes and wait until the cluster is healthy
def ensure_all_up(timeout=600, poll_seconds=5):
    """Start any stopped node, then wait until all three nodes show UN."""
    # start any stopped nodes
    for name in NODES:
        start_node(name)
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            # check whether all nodes are Up/Normal
            if count_up() == len(NODES):
                return True
        except Exception:
            pass  # nodetool may fail briefly while a node is starting
        time.sleep(poll_seconds) # wait before checking again
    return False
