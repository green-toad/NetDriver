using System;
using System.Buffers.Binary;
using System.Net.Sockets;
using AVcontrol;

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


                case Cat.Type.FileStreamConfig:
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

                case Cat.Type.FilePart:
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

        public async Task<bool> SendFile(string path, UInt16 chunkSize, CancellationToken ct=default, UInt16 timeout=2000)
        {
            var fileUid = Guid.NewGuid();
            var fi = new FileInfo(path);
            if (!fi.Exists) throw new FileNotFoundException(path);

            UInt32 chunkCount = (UInt32)((fi.Length + chunkSize - 1) / chunkSize);
            if (chunkCount == 0) return false;

            string fileName = Path.GetFileName(path);
            byte[] nameBytes = ToBinary.Utf16(fileName);

            // [nameLength:UInt16][filename:nameLength байт][size:UInt32][singlePartSize:UInt16]
            var config = new byte[2 + nameBytes.Length + 4 + 2];
            int offset = 0;
            BinaryPrimitives.WriteUInt16LittleEndian(config.AsSpan(offset), (ushort)nameBytes.Length); offset += 2;
            nameBytes.CopyTo(config, offset);                                                          offset += nameBytes.Length;
            BinaryPrimitives.WriteUInt32LittleEndian(config.AsSpan(offset), chunkCount);               offset += 4;
            BinaryPrimitives.WriteUInt16LittleEndian(config.AsSpan(offset), chunkSize);

            var SendConfig = await Send(Cat.Create(config, Cat.Type.FileStreamConfig, fileUid), timeout);
            if (SendConfig.body.content.Length == 1 && SendConfig.body.content[0] == 10)
            {
                return false;
            }
            else if (SendConfig.body.content.Length == 1 && SendConfig.body.content[0] == 15)
            {
                await using var fs = new FileStream(
                        path,
                        FileMode.Open,
                        FileAccess.Read,
                        FileShare.None,
                        bufferSize: chunkSize,
                        useAsync: true);

                var buffer = new byte[chunkSize];
                UInt32 chunckCounter = 0;
                bool accepted;
                while (!ct.IsCancellationRequested)
                {
                    accepted = false;

                    int read = await fs.ReadAsync(buffer.AsMemory(0, chunkSize), ct);
                    if (read == 0) break;

                    var payload = buffer[..read];
                    var cat = new Cat(new Cat.Head(fileUid, (UInt32)payload.Length, Cat.Type.FilePart), new Cat.Body(chunckCounter, payload));
                    UInt16 trys = 0;

                    while (!accepted)
                    {
                        var snd = await Send(cat);
                        trys++;
                        if (snd == null) continue;
                        if (FromBinary.LittleEndian<UInt32>(snd.body.content) == chunckCounter)
                        {
                            chunckCounter++;
                            accepted = true;
                        }
                        else
                        {
                            if (trys > 10)
                            {
                                await Send(Cat.Create([0], Cat.Type.DropFileStream, fileUid), timeout);
                                return false;
                            }
                        }
                    }
                }
                if (chunckCounter == chunkCount)
                    return true;
                else
                {
                    await Send(Cat.Create([0], Cat.Type.DropFileStream, fileUid));
                    return false;
                }
            }
            else
            {
                return false;
            }
        }
    }
}
