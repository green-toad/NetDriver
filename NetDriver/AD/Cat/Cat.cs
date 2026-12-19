using System.Buffers.Binary;

namespace NetDriver.AD
{
    public partial class Cat
    {
        public const int UidSize       = 16;
        public const int SizeSize      = 4;
        public const int TypeSize      = 1;
        public const int HeadSize      = UidSize + SizeSize + TypeSize;   // 21

        public const int UidOffset     = 0;
        public const int SizeOffset    = UidOffset + UidSize;             // 16
        public const int TypeOffset    = SizeOffset + SizeSize;           // 20

        public const int PartIndexSize = 4;

        public Head head { get; }
        public Body body { get; }

        public static Cat Create(byte[] content, Type type, Guid? answerTarget = null)
        {
            var head = new Head(answerTarget ?? Guid.NewGuid(), (UInt32)content.Length, type);
            return new Cat(head, new Body(head, content));
        }
        public Cat(Guid uid, Type type, Body body) : this(new Head(uid, (UInt32)body.WireLength, type), body)
        { }

        public Cat(Head head, Body body)
        {
            this.head = head;
            this.body = body;
        }

        public Cat(byte[] frame)
        {
            if (frame.Length < HeadSize)
                throw new FormatException($"frame shorter than head ({frame.Length} < {HeadSize})");

            head = new Head(frame.AsSpan(0, HeadSize));
            if (frame.Length - HeadSize != head.contentSize)
                throw new FormatException("frame size does not match head.contentSize");

            body = new Body(head, frame[HeadSize..]);
        }

        public byte[] Compress()
        {
            if (head.contentSize != body.WireLength)
                throw new InvalidOperationException("head.contentSize != body size");

            var res = new byte[HeadSize + body.WireLength];
            head.WriteTo(res);
            body.WriteTo(res.AsSpan(HeadSize));
            return res;
        }

        public class Head
        {
            public readonly Guid uid;
            public readonly UInt32 contentSize;
            public readonly Type type;

            public Head(Guid uid, UInt32 contentSize, Type type)
            {
                this.uid = uid;
                this.contentSize = contentSize;
                this.type = type;
            }

            public Head(ReadOnlySpan<byte> bytes)
            {
                if (bytes.Length != HeadSize)
                    throw new FormatException($"Wrong head size: {bytes.Length}, expected {HeadSize}");

                uid         = new Guid(bytes.Slice(UidOffset, UidSize));
                contentSize = BinaryPrimitives.ReadUInt32LittleEndian(bytes[SizeOffset..]);
                type        = (Type)bytes[TypeOffset];
            }

            public void WriteTo(Span<byte> dest)
            {
                uid.TryWriteBytes(dest[UidOffset..]);
                BinaryPrimitives.WriteUInt32LittleEndian(dest[SizeOffset..], contentSize);
                dest[TypeOffset] = (byte)type;
            }

            public static byte[] Compress(Head head)
            {
                var res = new byte[HeadSize];
                head.WriteTo(res);
                return res;
            }
        }

        public class Body
        {
            public readonly UInt32? packNumInFlow;
            public readonly byte[] content;

            public Body(Head head, byte[] wire)
            {
                if (head.type == Type.FilePart)
                {
                    if (wire.Length < PartIndexSize)
                        throw new FormatException("FilePart body shorter than chunk index");

                    packNumInFlow = BinaryPrimitives.ReadUInt32BigEndian(wire);
                    content = wire[PartIndexSize..];
                }
                else
                {
                    content = wire;
                }
            }

            public Body(UInt32? packNumInFlow, byte[] content)
            {
                this.packNumInFlow = packNumInFlow;
                this.content = content;
            }

            public int WireLength => (packNumInFlow == null ? 0 : PartIndexSize) + content.Length;

            public void WriteTo(Span<byte> dest)
            {
                if (packNumInFlow != null)
                {
                    BinaryPrimitives.WriteUInt32BigEndian(dest, packNumInFlow.Value);
                    content.CopyTo(dest[PartIndexSize..]);
                }
                else
                {
                    content.CopyTo(dest);
                }
            }

            public static byte[] Compress(Body body)
            {
                var res = new byte[body.WireLength];
                body.WriteTo(res);
                return res;
            }
        }

        public enum Type : byte
        {
            PING = 0,
            PONG = 1,
            Single = 2,
            Request = 3,
            Answer = 4,
            FileStreamConfig = 5,
            FilePart = 6,
            DropFileStream = 7,
        }
    }
}
