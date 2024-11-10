servers=("S1" "S2" "S3" "S4" "S5" "S6" "S7")

for server in "${servers[@]}"; do
    (go run main.go "$server" &)
done

wait
