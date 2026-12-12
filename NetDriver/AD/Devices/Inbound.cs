using System;
using System.IO.Pipelines;
using System.Net.Sockets;
using System.Threading.Channels;

namespace NetDriver.AD.Devices
{
    // он должен принимать трафик и вкидывать его в очередь на обработку
    internal class InboundDevice : IAsyncDisposable
    {
        private readonly CancellationTokenSource _cts;
        private readonly Task _reader;
        private readonly IComposer _composer;

        public InboundDevice(IComposer composer)
        {
            _cts = CancellationTokenSource.CreateLinkedTokenSource(composer.Ct);
            _composer = composer;
            _reader = Task.Run(Reading);
        }

        public async ValueTask DisposeAsync()
        {
            _cts.Cancel();
            try { await _reader; } catch (Exception e) { _composer.Loger.Error(this, e); }
            _cts.Dispose();
        }

        private async Task Reading()
        {
            try
            {
                while (!_cts.IsCancellationRequested)
                {
                    try
                    {
                        Memory<byte> buffer = _composer.Inbounds.Writer.GetMemory(4096);
                        var recivedLenght = await _composer.Socket.ReceiveAsync(buffer, _cts.Token);

                        _composer.Loger.Log(this, "catch something");

                        if (recivedLenght == 0)
                        {
                            _composer.DisconnectEvent(_composer.Socket); // токен отменится при вызове поэтому break не нужен
                            break;
                        }
                        _composer.Inbounds.Writer.Advance(recivedLenght);
                        await _composer.Inbounds.Writer.FlushAsync(_cts.Token);
                    }
                    catch (OperationCanceledException) { }
                    catch (Exception e) { _composer.Loger.Error(this, e); }
                }
            }
            catch (OperationCanceledException) { }
        }
    }
}
