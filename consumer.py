
from kafka import KafkaConsumer
import networkx as nx
import statistics
import time

TOPIC = "wiki-vote3"
BROKER = "localhost:9092"
time_start = time.time()
def effective_diameter(G, quantile=0.9):
    """Approximate the 90th percentile of shortest path lengths."""
    try:
        lengths = []
        for comp in nx.connected_components(G.to_undirected()):
            subG = G.subgraph(comp)
            sp = dict(nx.all_pairs_shortest_path_length(subG))
            for s in sp:
                lengths.extend(sp[s].values())
        if not lengths:
            return 0
        return round(statistics.quantiles(lengths, n=100)[int(quantile * 100) - 1], 2)
    except Exception:
        return 0

def print_metrics(G, edges):
    nodes = G.number_of_nodes()

    # Largest WCC
    wcc_nodes = max(nx.connected_components(G.to_undirected()), key=len)
    wcc_subgraph = G.subgraph(wcc_nodes)
    wcc_edges = wcc_subgraph.number_of_edges()

    # Largest SCC
    scc_nodes = max(nx.strongly_connected_components(G), key=len)
    scc_subgraph = G.subgraph(scc_nodes)
    scc_edges = scc_subgraph.number_of_edges()

    # Graph-level metrics
    avg_clust = nx.average_clustering(G.to_undirected())
    num_tri = sum(nx.triangles(G.to_undirected()).values()) // 3
    frac_closed_tri = avg_clust
    try:
        diameter = nx.diameter(G.to_undirected().subgraph(wcc_nodes))
    except Exception:
        diameter = 0
    eff_diam = effective_diameter(G)

    print(f"""
                NEXT UPDATE
Edges: {edges}
Nodes: {nodes}

Largest WCC:
  Nodes = {len(wcc_nodes)} ({len(wcc_nodes)/nodes:.3f})
  Edges = {wcc_edges} ({wcc_edges/edges:.3f})

Largest SCC:
  Nodes = {len(scc_nodes)} ({len(scc_nodes)/nodes:.3f})
  Edges = {scc_edges} ({scc_edges/edges:.3f})

Graph-level Metrics:
  Triangles = {num_tri}
  Avg. clustering coefficient = {avg_clust:.4f}
  Fraction of closed triangles = {frac_closed_tri/3:.5f}
  Diameter = {diameter}
  90% effective diameter = {eff_diam}
""")

def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=[BROKER],
        auto_offset_reset='latest',
        enable_auto_commit=True,
        group_id='graph-group'
    )

    G = nx.DiGraph()
    edges = 0
    nodes = set()
    last_msg_time = time.time()

    print("Listening for edges...")

    for msg in consumer:
        src, dst = msg.value.decode('utf-8').split(',')
        nodes.update([src, dst])
        G.add_edge(src, dst)
        edges += 1
        last_msg_time = time.time()

        # Print partial updates every 50000 edges
        if edges % 50000 == 0:
            print_metrics(G, edges)

        # stop when all messages consumed
        if edges >= 103689:
            print_metrics(G, edges)
            time_end = time.time()
            print(f"Total time taken: {time_end - time_start:.2f} seconds")
            break

        # Stop if no new messages for 5 seconds
        # if time.time() - last_msg_time > 5:
        #     break

    # print("\n Final Metrics after all edges processed:")
    # print_metrics(G, edges)

if __name__ == "__main__":
    main()