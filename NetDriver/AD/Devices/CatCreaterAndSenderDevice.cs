using AVcontrol;

namespace NetDriver.AD.Devices
{
    internal class CatSenderDevice : IAsyncDisposable
    {
        private readonly CancellationTokenSource _cts;
        private readonly IComposer _composer;

        public CatSenderDevice(IComposer composer)
        {
            _cts = CancellationTokenSource.CreateLinkedTokenSource(composer.Ct);
            _composer = composer;
        }


        /*
        идея:
        1) узнать данные файла
        2) отправитьсообщение конфигурации
        3) получить ответ с подтверждением (подтверждение о получении все таки отправляет длодер, ибо одному ему известно, удалось инициализировать файл, или нет)
        4) отправлять пакеты, последовательно? (нам нужно отслеживать повторяющиеся если что, поэтому лучше по порядку что бы не хранить массив всех пришедшых и не проверять его каждый раз. . . придется отказаться от реверсивной и хаотичной отправки. .  ровно по одному фрейму последоватьельно. медленнее, но, менее затратно по ресам =)
        5) на каждый пакет получаем подтверждение, если нет -- ждем пока не отправим. только если получили - кидаем следующий
       *6) если стрим ложится кидаем сообщение о дропе и ответа не ждем
        */

        public async Task FileConfigAck(Guid fuid, bool success)
        {
            await _composer.Outbounds.Writer.WriteAsync(Cat.FileConfigAck(fuid, success ? Cat.FileAck.Accept : Cat.FileAck.Reject), _cts.Token);
        }
        public async Task FileChunckAck(Guid fuid, UInt32 index)
        {
            await _composer.Outbounds.Writer.WriteAsync(Cat.ChunkAck(fuid, index), _cts.Token);
        }
        public async Task<bool> SendFile(string path, UInt16 chunkSize)
        {
            var fileUid = Guid.NewGuid();
            var fi = new FileInfo(path);
            if (!fi.Exists) throw new FileNotFoundException(path);

            UInt32 chunkCount = (UInt32)((fi.Length + chunkSize - 1) / chunkSize);
            if (chunkCount == 0) return false;

            string fileName = Path.GetFileName(path);

            var ConfigRequest = await CreateRequest(Cat.FileStart(fileUid, new Cat.FileConfig(fileName, chunkCount, chunkSize)), 5000);
            if (ConfigRequest.AsFileConfigAck() != Cat.FileAck.Accept) return false;


            await using (var fs = new FileStream(
                    path,
                    FileMode.Open,
                    FileAccess.Read,
                    FileShare.None,
                    bufferSize: chunkSize,
                    useAsync: true))
            {
                var buffer = new byte[chunkSize];
                UInt32 chunckIndex = 0; // начинаем считать чанки с нуля
                bool accepted;
                while (!_cts.IsCancellationRequested)
                {
                    accepted = false;

                    int read = await fs.ReadAsync(buffer.AsMemory(0, chunkSize), _cts.Token);
                    if (read == 0) break;

                    var payload = buffer[..read];
                    var cat = Cat.FileChunk(fileUid, chunckIndex, payload);
                    UInt16 trys = 0;

                    while (!accepted)
                    {
                        if (trys > 10)
                        {
                            await _composer.Outbounds.Writer.WriteAsync(Cat.FileDrop(fileUid), _cts.Token);
                            return false;
                        }
                        var snd = await CreateRequest(cat, 5000);
                        trys++;
                        if (snd == null) continue;
                        if (snd.AsChunkAck() == chunckIndex)
                        {
                            chunckIndex++;
                            accepted = true;
                            continue;
                        }
                    }
                }
                if (chunckIndex == chunkCount) return true;
                else
                {
                    await _composer.Outbounds.Writer.WriteAsync(Cat.FileDrop(fileUid), _cts.Token);
                    return false;
                }
            }
        }

        public async Task<Cat?> Send(Cat cat, UInt16 timeout)
        {
            _composer.Loger.Log(this, "let`s try send");
            switch (cat.head.type)
            {
                case Cat.Type.Request:
                    _composer.Loger.Log(this, "try with answer");
                    return await CreateRequest(cat, timeout);

                default:
                    _composer.Loger.Log(this, "single message");
                    await _composer.Outbounds.Writer.WriteAsync(cat);
                    return null;
            }
        }

        private async Task<Cat?> CreateRequest(Cat cat, UInt16 timeout)
        {
            using (var token = CancellationTokenSource.CreateLinkedTokenSource(_composer.Ct))
            {
                token.CancelAfter(timeout);
                var tcs = new TaskCompletionSource<Cat>(TaskCreationOptions.RunContinuationsAsynchronously);
                _composer.AnswerRequests.TryAdd(cat.head.uid, tcs);
                await _composer.Outbounds.Writer.WriteAsync(cat, _cts.Token); // теперь гонок нет

                using (token.Token.Register(() =>
                {
                    if (_composer.AnswerRequests.TryRemove(cat.head.uid, out var tcsLocal))
                        tcsLocal.TrySetCanceled();
                }))
                {
                    try
                    {
                        await tcs.Task.WaitAsync(token.Token);
                        // _composer.AnswerRequests скорее всего удаляется где то не здесь
                        return tcs.Task.Result;
                    }
                    catch (OperationCanceledException)
                    {
                        _composer.AnswerRequests.Remove(cat.head.uid, out _);
                        return null;
                    }
                }
            }
        }

        public ValueTask DisposeAsync()
        {
            _cts.Cancel();
            _cts.Dispose();
            return ValueTask.CompletedTask;
        }
    }
}
