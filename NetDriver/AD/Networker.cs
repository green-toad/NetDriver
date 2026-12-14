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
            string downloadsPath="./Downloads"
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

        public async Task<Cat?> Send(Cat cat, UInt16 timeout=2000)
        {
            _composer.Loger.Log(this, "let`s try send");
            switch (cat.head.type)
            {
                case Cat.Type.Request:
                    _composer.Loger.Log(this, "try with answer");
                    await _composer.Outbounds.Writer.WriteAsync(cat);
                    using (var token = CancellationTokenSource.CreateLinkedTokenSource(_composer.Ct))
                    {
                        token.CancelAfter(timeout);
                        var tcs = new TaskCompletionSource<Cat>(TaskCreationOptions.RunContinuationsAsynchronously);
                        _composer.AnswerRequests.TryAdd(cat.head.uid, tcs);

                        using (token.Token.Register(() =>
                        {
                            if (_composer.AnswerRequests.TryRemove(cat.head.uid, out var tcsLocal))
                                tcsLocal.TrySetCanceled();
                        }))
                        {
                            try
                            {
                                await tcs.Task.WaitAsync(token.Token);
                                return tcs.Task.Result;
                            }
                            catch (OperationCanceledException)
                            {
                                _composer.AnswerRequests.Remove(cat.head.uid, out _);
                                return null;
                            }
                        }
                    }

                default:
                    _composer.Loger.Log(this, "single message");
                    await _composer.Outbounds.Writer.WriteAsync(cat);
                    return null;
            }
        }

        public async Task SendFile(string pathToFile, UInt16 timeout=2000)
        {

        }
    }
}
