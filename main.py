from dataclasses import dataclass
import uuid
import json
from websockets.exceptions import ConnectionClosedError
from websockets.asyncio.server import serve
import asyncio
import os


@dataclass
class User:
    connection: object
    name: str
    is_host: bool = False

rooms = {}

def create_room(rooms: dict, user: User, url: str):
    room = {"host" : user, 
            "timestamp" : 0.0, 
            "is_playing" : False, 
            "users": [user],
            "url": url}
    room_id = uuid.uuid4()
    rooms[room_id] = room
    return room_id

def join_room(room_id: uuid.UUID, user: User):
    room = get_room(room_id)
    room["users"].append(user)
    return room["timestamp"], room["is_playing"], room["url"]

def leave_room(room_id: uuid.UUID, user: User):
    room = get_room(room_id)
    
    try:
        room["users"].remove(user)
    except ValueError:
        return

    if len(room["users"]) == 0:
        rooms.pop(room_id, None)
        return
    
    if user.is_host:
        room["users"][0].is_host = True

def get_room(room_id: uuid.UUID):
    room = rooms.get(room_id)
    
    if room is None:
        raise ValueError("Room not found")
    
    return room

def play(room_id: uuid.UUID, timestamp: float):
    room = get_room(room_id)
    
    room["is_playing"] = True
    room["timestamp"] = round(timestamp, 1)

def pause(room_id: uuid.UUID, timestamp: float):
    room = get_room(room_id)
        
    room["is_playing"] = False
    room["timestamp"] = round(timestamp, 1)

def seek(room_id: uuid.UUID, timestamp: float):
    room = get_room(room_id)
        
    room["timestamp"] = round(timestamp, 1)

async def broadcast(room: dict, payload: dict, sending_user: User):
    for user in room["users"]:
        if user != sending_user:
            socket = user.connection
            await socket.send(json.dumps(payload))


async def handler(websocket):
    default_user = User(connection=websocket, name="anonymous")
    room_id = None
    print("New connection established")
    try:
        while True:
            message = await websocket.recv()
            message = json.loads(message)
            event = message["event"]
            room_id = message["room_id"]
            if room_id:
                room_id = uuid.UUID(room_id)
            try:
                match event:
                    case "create":
                        default_user.name = message["payload"]["name"]
                        url = message["payload"]["url"]
                        room_id = create_room(rooms, default_user, url)
                        print(f"Room created: {room_id} by {default_user.name}")
                        share_code = f"{str(room_id)}|{url}"
                        await websocket.send(json.dumps({"room_id": str(room_id), "share_code": share_code}))

                    case "join":
                        default_user.name = message["payload"]["name"]
                        timestamp, is_playing, url = join_room(room_id, default_user)
                        print(f"User {default_user.name} joined room {room_id}")
                        await websocket.send(json.dumps({ "event": "sync",
                                                        "payload": {"timestamp": timestamp, 
                                                                    "is_playing": is_playing,
                                                                    "url": url}}))

                    case "play":
                        print(f"User {default_user.name} played at {message['payload']['timestamp']}s in room {room_id}")
                        play(room_id, message["payload"]["timestamp"])
                        room = get_room(room_id)
                        payload = {"event": "play", "payload": {"timestamp": room["timestamp"], "is_playing": room["is_playing"]}}
                        await broadcast(room, payload, default_user)

                    case "pause":
                        print(f"User {default_user.name} paused at {message['payload']['timestamp']}s in room {room_id}")
                        pause(room_id, message["payload"]["timestamp"])
                        room = get_room(room_id)
                        payload = {"event": "pause", "payload": {"timestamp": room["timestamp"], "is_playing": room["is_playing"]}}
                        await broadcast(room, payload, default_user)

                    case "seek":
                        print(f"User {default_user.name} seeked to {message['payload']['timestamp']}s in room {room_id}")
                        seek(room_id, message["payload"]["timestamp"])
                        room = get_room(room_id)
                        payload = {"event": "seek", "payload": {"timestamp": room["timestamp"], "is_playing": room["is_playing"]}}
                        await broadcast(room, payload, default_user)

                    case "send_message":
                        print(f"User {default_user.name} sent a message in room {room_id}")
                        room = get_room(room_id)
                        payload = {"event": "send_message", "payload": {"user_name": default_user.name, "text": message["payload"]["text"]}}
                        await broadcast(room, payload, default_user)

                    case "timestamp_update":
                        room = get_room(room_id)
                        room["timestamp"] = message["payload"]["timestamp"]
                        print(f"Time has been updated to {room['timestamp']}")
            except ValueError:
                print(f"Room {room_id} not found, skipping event")
                await websocket.send(json.dumps({
                    "event": "error",
                    "payload": {"message": "Room not found"}
                }))




    except ConnectionClosedError:
        print(f"User {default_user.name} disconnected from room {room_id}")
        if room_id is not None:
            leave_room(room_id, default_user)

async def main():
    port = int(os.environ.get("PORT", 6789))
    async with serve(handler, "0.0.0.0", port) as server:
        await server.serve_forever()

if __name__ == "__main__":
    asyncio.run(main())