using System;
using System.Collections.Concurrent;
using System.IO.Compression;
using AVcontrol;

namespace NetDriver.AD.Devices
{
    /*
    концепция: модуль, которых хранит словарь скачивающихся паралельно файлов, принимает в себя фреймы с конкретным uid и фасует их по соответствующим фйлам
    есть канал, и функция обработчик, и есть функция записи. . . кусок с записью в файл стащим из AE
    тк нумеруем фреймы и прописываем размер мы заранее знаем, на какое конкретно место писать нужную инфу
    с чтением и отправкой будет либо отдельный девайс либо сложная функция. . пока хз
    */

    internal class FileDownloaderDevice : IAsyncDisposable
    {
        private readonly CancellationTokenSource _cts;
        private readonly Task _dlowding;
        private readonly IComposer _composer;

        private readonly ConcurrentDictionary<Guid, FileSettings> _fileContainer;

        public FileDownloaderDevice(IComposer composer)
        {
            _cts = CancellationTokenSource.CreateLinkedTokenSource(composer.Ct);
            _composer = composer;
            _dlowding = Task.Run(DownloadingFiles);

            _fileContainer = new();
        }

        private async Task DownloadingFiles()
        {
            bool ready = false;
            await foreach(var filePart in _composer.FileDownloadRequest.Reader.ReadAllAsync(_cts.Token))
            {
                /*
                здесь обработаем и конфигурацию (создание файла) и запись по нужному месту. (тоесть, избавимся от второй очереди, и писать будем прям здесь)
                */
                try
                {
                    switch (filePart.head.type)
                    {
                        case Cat.Type.FileStreamConfig:
                            try
                            {
                                //                                                                (количество чанков)
                                //content in cat body [name lenght : UInt16][filename : namelenght][size : UInt32][single part size : UInt16]
                                Int32 offset = 0;
                                UInt16 lenght = FromBinary.LittleEndian<UInt16>(filePart.body.content.AsSpan(offset, 2));
                                offset += 2;
                                string filename = Path.Combine(_composer.DownloadsPath, Path.GetFileName(FromBinary.Utf16(filePart.body.content.AsSpan(offset, lenght))));
                                offset += lenght;
                                UInt32 size = FromBinary.LittleEndian<UInt32>(filePart.body.content.AsSpan(offset, 4));
                                offset += 4;
                                UInt16 singlePartSize = FromBinary.LittleEndian<UInt16>(filePart.body.content.AsSpan(offset, 2));

                                var fs = new FileStream(filename, FileMode.CreateNew, FileAccess.Write, FileShare.None, 4096, true);

                                _fileContainer.TryAdd(filePart.head.uid, new FileSettings(filename, size, singlePartSize, fs));
                                await _composer.Outbounds.Writer.WriteAsync(Cat.Create([15], Cat.Type.Answer, filePart.head.uid));
                            }
                            catch (Exception e)
                            {
                                _composer.Loger.Error(this, e);
                                await _composer.Outbounds.Writer.WriteAsync(Cat.Create([10], Cat.Type.Answer, filePart.head.uid));
                                if (_fileContainer.TryRemove(filePart.head.uid, out var rtd))
                                {
                                    await rtd.FS.DisposeAsync();
                                    try{ File.Delete(rtd.Filename); } catch (Exception ee) { _composer.Loger.Error(this, ee); }
                                }
                            }

                            break;



                        case Cat.Type.FilePart:
                                // content in cat body --> only file content ☆*: .｡. o(≧▽≦)o .｡.:*☆
                                ready = false;
                                if (_fileContainer.TryGetValue(filePart.head.uid, out var res))
                                {
                                    //                  (конкретно здесь гарантируется наличие)
                                    if (filePart.body.packNumInFlow.Value < res.writeNow)
                                    {
                                        await _composer.Outbounds.Writer.WriteAsync(Cat.Create(ToBinary.LittleEndian<UInt32>(filePart.body.packNumInFlow.Value), Cat.Type.Answer, filePart.head.uid));
                                        break;
                                    }
                                    Int64 startPosition = (Int64)filePart.body.packNumInFlow.Value * res.SinglePartSize;
                                    res.FS.Position = startPosition;
                                    await res.FS.WriteAsync(filePart.body.content, _cts.Token);
                                    res.writeNow++;
                                    await _composer.Outbounds.Writer.WriteAsync(Cat.Create(ToBinary.LittleEndian<UInt32>(filePart.body.packNumInFlow.Value), Cat.Type.Answer, filePart.head.uid));
                                    ready = res.writeNow == res.Size;
                                }
                                if (ready)
                                {
                                    if (_fileContainer.TryRemove(filePart.head.uid, out var readyToDie))
                                    {
                                        await readyToDie.FS.DisposeAsync();
                                    }
                                    ready = false;
                                }
                                break;
                            case Cat.Type.DropFileStream:
                                if (_fileContainer.TryRemove(filePart.head.uid, out var rTD))
                                {
                                    await rTD.FS.DisposeAsync();
                                    File.Delete(rTD.Filename);
                                }
                                break;
                            }
                            }
                catch (Exception e) { _composer.Loger.Error(this, e); }
            }
        }
        public async ValueTask DisposeAsync()
        {
            await _cts.CancelAsync();
            try { await _dlowding; } catch (Exception e) { _composer.Loger.Error(this, e); }

            foreach (var kv in _fileContainer)
            {
                if (_fileContainer.TryRemove(kv.Key, out var fs))
                {
                    try { await fs.FS.DisposeAsync(); } catch (Exception e) { _composer.Loger.Error(this, e); }
                }
            }
            _cts.Dispose();
        }

        private sealed class FileSettings(string fln, UInt32 sz, UInt16 spsz, FileStream fs)
        {
            public readonly string Filename = fln;
            public readonly UInt32 Size = sz;
            public readonly UInt16 SinglePartSize = spsz;
            public readonly FileStream FS = fs;
            public UInt32 writeNow = 0;
        }
        /*
        иможно было бы сделать подкласс агрегатор, в котором работать и писать все в файл, и под каждый файл создавать свой объект
        это быо бы красиво, но, оверкилл. . . я почти уверен, что ни один здоровый человек на станет в паралеле перекидывать 150+ файлов
        и при этом ждать от пересылки асинхронной работы настолько, что бы все файлы пришли одновременно. . . будем работать в синхроне, этого хватит
        а добавление класса переусложнит код (мне лень потом копаться в сложной штуке)
        */
    }
}
