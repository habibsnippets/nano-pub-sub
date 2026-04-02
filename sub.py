import zmq
import time

context = zmq.Context()

sub = context.socket(zmq.SUB)   
sub.connect("tcp://localhost:5555")
sub.setsockopt(zmq.SUBSCRIBE, b"")  #no filter  

pub = context.socket(zmq.PUB)
pub.bind("tcp://*:5556")

print("sub ready")

while True:
    frames = sub.recv_multipart()
    #send the received msgs immediately to the pub
    pub.send_multipart(frames)