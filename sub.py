import zmq
import time

#create context
context = zmq.Context()
#create the socket for sub
socket = context.socket(zmq.SUB)
#connect to publisher
socket.connect("tcp://localhost:5555")#attach to PUB endpoint 
# #set topic filter
# topic="sensor"
# socket.setsockopt_string(zmq.SUBSCRIBE,topic) # Accept message if m[0:k]=topic
# #or: socket.setsockopt(zmq.SUBSCRIBE, topic.encode())
# '''
# if  socket.setsockopt(zmq.SUBSCRIBE, b"")
# means that you have bypasse the filter and that you will receive all messages
# '''
# print("Subscribed to topic", topic)  

# #recieve loop
# while True:
#     message=socket.recv_string() #decodes bytes into string
#     print("Received:", message)

#sub to everything without any filter

socket.setsockopt(zmq.SUBSCRIBE, b"")

while True:
    #receive multipart messages and returns a list of byte parts
    seq_bytes , time_bytes = socket.recv_multipart()
    #record the time
    recv_time = time.time_ns()
    #reverse conversion :byte s-> string -> int
    seq = int(seq_bytes.decode())
    send_time = int(time_bytes.decode())

    #compute the latency 
    latency = recv_time - send_time #in ns
    latency_ms = latency/1000000 #in ms 

    print("Received seq", seq, "with latency", latency_ms, "ms")
