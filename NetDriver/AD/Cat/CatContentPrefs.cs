using System;
using System.Buffers.Binary;
using System.Text;

namespace NetDriver.AD
{
    public partial class Cat
    {
        public const int  NameLenSize    = 2;   // only for FileConfig
        public const int  ChunkCountSize = 4;   // only for FileConfig [chunkCount : UInt32 LE]
        public const int  ChunkSizeSize  = 2;   // only for FileConfig [chunkSize : UInt16 LE]
        public const int  ChunkAckSize   = 4;   // confirmation: [index : UInt32 LE]
        public static readonly byte[] DropPayload = [0];

        public enum FileAck : byte { Reject = 10, Accept = 15 }
        //                              [nameLen][name UTF-16][chunkCount][chunkSize]
        public readonly record struct FileConfig(string Name, UInt32 ChunkCount, UInt16 ChunkSize)
        {
            public byte[] Encode()
            {
                var name = Encoding.Unicode.GetBytes(Name);
                if (name.Length > UInt16.MaxValue)
                    throw new ArgumentException("file name is too long", nameof(Name));

                var buf = new byte[NameLenSize + name.Length + ChunkCountSize + ChunkSizeSize];
                var span = buf.AsSpan();
                int pos = 0;

                BinaryPrimitives.WriteUInt16LittleEndian(span[pos..], (UInt16)name.Length); pos += NameLenSize;
                name.CopyTo(span[pos..]);                                                   pos += name.Length;
                BinaryPrimitives.WriteUInt32LittleEndian(span[pos..], ChunkCount);          pos += ChunkCountSize;
                BinaryPrimitives.WriteUInt16LittleEndian(span[pos..], ChunkSize);
                return buf;
            }

            public static FileConfig Decode(ReadOnlySpan<byte> data)
            {
                if (data.Length < NameLenSize)
                    throw new FormatException("FileConfig is too short");

                int nameLen = BinaryPrimitives.ReadUInt16LittleEndian(data);
                if (data.Length != NameLenSize + nameLen + ChunkCountSize + ChunkSizeSize)
                    throw new FormatException("FileConfig has wrong size");

                int pos = NameLenSize;
                var name = Encoding.Unicode.GetString(data.Slice(pos, nameLen)); pos += nameLen;
                var count = BinaryPrimitives.ReadUInt32LittleEndian(data[pos..]); pos += ChunkCountSize;
                var size = BinaryPrimitives.ReadUInt16LittleEndian(data[pos..]);
                return new FileConfig(name, count, size);
            }
        }

        public static Cat FileStart(Guid fileUid, FileConfig config)
            => Create(config.Encode(), Type.FileStreamConfig, fileUid);

        public static Cat FileChunk(Guid fileUid, UInt32 index, byte[] data)
            => new(fileUid, Type.FilePart, new Body(index, data));





        public static Cat FileConfigAck(Guid fileUid, FileAck ack)
            => Create([(byte)ack], Type.Answer, fileUid);

        public static Cat ChunkAck(Guid fileUid, UInt32 index)
        {
            var buf = new byte[ChunkAckSize];
            BinaryPrimitives.WriteUInt32LittleEndian(buf, index);
            return Create(buf, Type.Answer, fileUid);
        }




        public static Cat FileDrop(Guid fileUid)
            => Create(DropPayload, Type.DropFileStream, fileUid);





        public FileConfig AsFileConfig() => FileConfig.Decode(body.content);

        public FileAck? AsFileConfigAck()
            => body.content is [var b] && Enum.IsDefined((FileAck)b) ? (FileAck)b : null;

        public UInt32? AsChunkAck()
            => body.content.Length == ChunkAckSize
                ? BinaryPrimitives.ReadUInt32LittleEndian(body.content)
                : null;
    }
}
