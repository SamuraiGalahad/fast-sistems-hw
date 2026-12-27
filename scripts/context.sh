# Source from the repository root.
mkdir -p .run
export KUBECONFIG="$PWD/.run/kubeconfig"
kind get kubeconfig --name pulse-lab > "$KUBECONFIG" && chmod 600 "$KUBECONFIG"
