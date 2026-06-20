#---------------------------------------------------------------------------------[NOTES]------------------
# using Queue


#-------------------------------------------------------------------------------- [Libraries]---------------
import uuid
from collections import deque
import time
#---------------------------------------------------------------------------------class(1)------------------
#1) creates the essential data packet—the "foundational data"—and gives it a timestamp and ID so the system can track it in real time as it moves through the broker.
class Message:
    def __init__(self,payload):
        self.id = uuid.uuid4()
        self.payload = payload
        self.timestamp = time.time()

#---------------------------------------------------------------------------------class(2)------------------
# 2) 🎯 It acts as the destination or the "endpoint" in the data flow, capturing the incoming message packet and showing exactly where that data landed.
class Subscriber:
    def __init__(self,name):
        self.name=name
    def receive(self,message, topic_name):
        self.message=message
        self.topic_name=topic_name
        print(f"[{self.name}] Received from {self.topic_name}")

#---------------------------------------------------------------------------------class(3)------------------
class Topic:
    def __init__(self,name):
        self.name=name;
        self.message_queue=deque()
        self.subscribers=[]
        self.next_sub_index=0
    def add_message(self,msg): # type: ignore
        self.message_queue.append(msg)

#---------------------------------------------------------------------------------class(4)------------------
class MessageBroker:
    def __init__(self):
        self.topics={}

    def create_topic(self, topic_name):
        if(topic_name in self.topics):
            return True
        else :
           self.topics[topic_name] = Topic(topic_name)

    def subscribe(self,worker,topic_name):
        if(topic_name in self.topics  ):
            self.topics[topic_name].subscribers.append(worker)
            return True
        return False
    def publish(self,topic_name,message):
        if topic_name in self.topics:
            self.topics[topic_name].message_queue.append(message)
            return True
        return False
    


# ==============================================================================
# 🎮 TESTING ENVIRONMENT
# ==============================================================================
if __name__ == "__main__":
    # 1. Create the main Message Broker system
    broker = MessageBroker()
    print("💼 Message Broker initialized.")

    # 2. Create a new topic channel
    topic_name = "news_updates"
    broker.create_topic(topic_name)
    print(f"📢 Created topic channel: '{topic_name}'")

    # 3. Create two subscribers (workers)
    alice = Subscriber("Alice")
    bob = Subscriber("Bob")

    # 4. Subscribe our workers to the topic channel
    broker.subscribe(alice, topic_name)
    broker.subscribe(bob, topic_name)
    print(f"👥 Alice and Bob have subscribed to '{topic_name}'.")

    # 5. Publish a message to the channel
    print("\n📬 Publishing a message...")
    test_message = Message(payload="Breaking News: You successfully built a Message Broker!")
    broker.publish(topic_name, test_message)

    # 6. Check the queue inside the topic
    print(f"📦 Items currently sitting in '{topic_name}' queue: {len(broker.topics[topic_name].message_queue)}")