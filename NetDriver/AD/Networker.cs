using System;
using System.Net.Sockets;

namespace NetDriver.AD
{
    public delegate void DisconnectLink(Socket socket);
    public delegate void CatRetrievalEvent(Cat cat);

    public delegate Task<byte[]> Encrypt(byte[] data);
    public delegate Task<byte[]> Decrypt(byte[] data);

    public class Networker : IAsyncDisposable
    {
        private readonly IComposer _composer;
        public Networker(
            Socket socket,
            DisconnectLink disconEv,
            CatRetrievalEvent catchEv,
            Encrypt? encrypt = null,
            Decrypt? decrypt = null,
            bool enableLog = true,
            string downloadsPath = "./Downloads"
        )
        {
            _composer = new Composer(
                socket,
                disconEv,
                catchEv,
                encrypt,
                decrypt,
                enableLog,
                downloadsPath
            );
            Directory.CreateDirectory(_composer.DownloadsPath);
        }

        public async ValueTask DisposeAsync()
        {
            await _composer.DisposeAsync();
        }

        public Task<Cat?> Send(Cat cat, UInt16 timeout = 2000) => _composer.Sender.Send(cat, timeout);

        public Task<bool> SendFile(string path, UInt16 chunkSize) => _composer.Sender.SendFile(path, chunkSize);
    }
}
