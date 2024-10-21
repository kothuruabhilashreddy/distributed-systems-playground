## Steps to start the Project

# Inside the main directory the server side code (Paxos.go) is present
# Inside the client directory the client code and Testcase filea re present

## Steps to start server

# Make sure your terminal is pointing to main directory
#  run >> " go run paxos.go <Server_Name> " eg: go run paxos.go S1, to be ran for all the server
# <Server_Name> should be S1, S2, S3, S4, S5.
# By default the code handles to set not to listen to the other server calls, based on the liveservers in the test case set


## Steps to start client
# Once the servers are up, open a new terminal and point to new directory and run the below command
#  run >> " go run client.go " (with out quotes), make sure the servers are up before starting the client.