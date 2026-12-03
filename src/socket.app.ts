import { Server } from 'socket.io';
import { Server as HttpServer } from 'http';
import getUserDetailsFromToken from '../src/app/middleware/getUserDetailsFromToken.js';
import { getMyChatList } from '@app/module/chatList/chatlist.service.js';
import prisma from '@app/shared/prisma.js';
import callbackFn from '@app/utils/callbackFn.js';
import type { IMessage } from '@app/interface/message.js';

let connectUsers = new Set();
const userIdToGetSocketId = new Map<string, string>();
const SocketIdToGetUserId = new Map<string, string>();

const getSocketId = (userId: string): string | any => {
  const socketId = userIdToGetSocketId.get(userId);

  return socketId;
};
const getUserId = (socketId: string): string | any => {
  const userId = SocketIdToGetUserId.get(socketId);

  return userId;
};

const initiateSocketServer = (server: HttpServer) => {
  const io = new Server(server, {
    cors: {
      origin: '*',
    },
  });

  io.on('connection', async socket => {
    const token: any = socket.handshake.headers.token;
    const user = await getUserDetailsFromToken(token);
    userIdToGetSocketId.set(user?.id, socket?.id);
    SocketIdToGetUserId.set(socket?.id, user?.id);
    connectUsers.add(socket?.id);
    console.log('------------', connectUsers, '------------');
    console.log(user);

    //* Get online users
    socket.on('onlineUser', (data, callback) => {
      try {
        io.to(socket?.id).emit('onlineUser', Array.from(connectUsers));
        if (callback) {
          callback({
            success: true,
            message: 'Online users fetched successfully',
            data: Array.from(connectUsers),
          });
        }
      } catch (err) {
        console.log(err);
        if (callback) {
          callback({
            success: false,
            message: 'Error fetching online users',
            data: null,
          });
        }
      }
    });

    //* Get my chat list
    socket.on('my-chat-list', async (data, callback) => {
      const userId = data?.userId ?? user?.id;
      const chatList = await getMyChatList(userId);
      console.log(chatList);

      if (callback) {
        callback({
          success: true,
          message: 'Chat data fetched successfully',
          data: chatList,
        });
      }
    });

    //* Send message
    socket.on('send-message', async (data, callback) => {
      //* find chat
      const isExist = await prisma?.chats?.findFirst({
        where: {
          participant: {
            some: {
              userId: {
                in: [data?.senderId, data?.receiverId],
              },
            },
          },
        },
        select: {
          id: true,
        },
      });

      //!check if chat exist
      if (!isExist) {
        const newChat = await prisma?.chats?.create({
          data: {
            status: 'active',
            participant: {
              create: [
                { userId: data?.senderId },
                { userId: data?.receiverId },
              ],
            },
          },
          include: {
            participant: true,
          },
        });

        //!check new chat
        if (!newChat) {
          io.to(socket?.id).emit('error', {
            success: false,
            message: 'Error creating new chat',
            data: null,
          });
          throw callbackFn(callback, {
            success: false,
            message: 'Error creating new chat',
            data: null,
          });
        }

        data['chatId'] = newChat?.id;
      } else {
        data['chatId'] = isExist?.id;
      }

      // create message data format
      const messageData: IMessage = {
        chatId: data?.chatId,
        text: data?.text,
        imgUrl: data?.imgUrl,
        receiverId: data?.receiverId,
        senderId: data?.senderId,
      };

      //* save message to database
      const message = await prisma?.message?.create({
        data: messageData,
      });

      if (!message) {
        io.to(socket?.id).emit('error', {
          success: false,
          message: 'Error sending message',
          data: null,
        });
        throw callbackFn(callback, {
          success: false,
          message: 'Error sending message',
          data: null,
        });
      }

      const receiverSocketId = getSocketId(data?.receiverId) as string;

      if (receiverSocketId) {
        io.to(receiverSocketId).emit('new-message', {
          success: true,
          message: 'get a new message',
          data: message,
        });

        io.to(socket?.id).emit('new-message', {
          success: true,
          message: 'get a new message',
          data: message,
        });
      }

      callbackFn(callback, {
        success: true,
        message: 'Message sent successfully',
        data: message,
      });

    });

    //* Join room
    socket.on('join', async data => {
      io.emit('getData', {
        data: `My name is ${data?.name} and I have joined the room`,
        email: data?.email,
      });
      console.log('join data', data);
    });

    socket.on('disconnect', () => {
      console.log('A user disconnect id: ', socket?.id);
      userIdToGetSocketId.delete(user?.id);
      SocketIdToGetUserId.delete(socket?.id);
      connectUsers.delete(socket?.id);
    });
  });

  return io;
};

export default initiateSocketServer;
