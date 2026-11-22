using System.Net.Sockets;
using System.Threading.Channels;

namespace NetDriver.AD.Devices
{
    internal class OutboundDevice : IAsyncDisposable
    {
        private readonly CancellationTokenSource _cts;
        private readonly Task _writer;

        private readonly IComposer _composer;
        public OutboundDevice(IComposer composer)
        {
            _cts = CancellationTokenSource.CreateLinkedTokenSource(composer.Ct);
            _composer = composer;
            _writer = Task.Run(Writing);
        }

        private async Task Writing()
        {
            try
            {
                await foreach (var cat in _composer.Outbounds.Reader.ReadAllAsync(_cts.Token))
                {
                    _composer.Loger.Log(this, "let`s send something");
                    var a = await _composer.EncFunc(cat.Compress());
                    await _composer.Socket.SendAsync(a, _cts.Token);
                    _composer.Loger.Log(this, "we`r send all");
                }
            }
            catch (OperationCanceledException) { }
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                _cts.Cancel();
                await _writer;
                _cts.Dispose();
            }
            catch(Exception e)
            {
                _composer.Loger.Error(this, e);
            }
        }
    }
}
