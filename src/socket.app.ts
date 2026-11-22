import { Server } from 'socket.io';
import { Server as HttpServer } from 'http';

let connectUsers = [];

const initiateSocketServer = (server: HttpServer) => {
  const io = new Server(server, {
    cors: {
      origin: '*',
    },
  });

  io.on('connect', async socket => {
    connectUsers.push(socket?.id);
    // console.log(connectUsers)
    console.log('A user connect id: ', socket?.id);

    const token = socket.handshake.headers.token;
    console.log("-----------------",token)

    socket.on('join', async data => {
      io.emit('getData', { name: `My name is : ${data.name}`});
      console.log(data)
    });

    socket.on('disconnect', () => {
      console.log('A user disconnect id: ', socket?.id);
    });
  });

  return io;
};

export default initiateSocketServer;
