using System;

namespace NetDriver.AD.Devices
{
    internal class LogerDevice(bool logActive=true)
    {
        private readonly bool _logActivate = logActive;
        public void Error(Object obj, Exception ex)
        {
            Console.Write($"[{obj.GetType}] {ex.Message}" + "\n");
        }
        public void Log(object obj, string message)
        {
            if (_logActivate) Console.Write($"[{obj.GetType}] {message}" + "\n");
        }
    }
}
