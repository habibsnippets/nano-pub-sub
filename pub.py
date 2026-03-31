# creating a zmq context

import zmq
import time
context = zmq.Context() 

socket = context.socket(zmq.PUB)

#bind socket to a port
socket.bind("tcp://*:5555")


#before sending string give time for the subs to connect
#time.sleep(1)   


#count the seq number
seq=0   



while True:
    #current time in ns
    send_time=time.time_ns()    
    #convert num to string then to bytes
    seq_bytes = str(seq).encode()
    time_bytes = str(send_time).encode()

    # so i want to send multiple parts of the message - seq + time
    socket.send_multipart([seq_bytes,time_bytes])

    print("Sent:", seq, send_time)

    #increment the seq num
    seq+=1

    #topic="sensor"
    #data="temperature=25"   
    # message=f"{topic} {data}"
    # socket.send_string(message) #equivalent to socket.send(b"sensor temperature=25") ,send_string() is a wrapper over send()
    # '''
    # zeromq does not send raw bytes directly using send()
    # it wraps them into a message frame , m =[byte array]
    # '''
    # print("Sent:", message)
    time.sleep(1)   


#clean up
socket.close()
context.destroy()
