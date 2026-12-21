using System.Net.Sockets;
using System.Text;

namespace V380Decoder.src
{
    public class RtspSession
    {
        private readonly int id;
        private readonly TcpClient tcp;
        private readonly NetworkStream ns;
        private readonly RtspServer server;
        private Thread readThread;
        private volatile bool playing;
        private volatile bool alive = true;

        private byte videoCh = 0;
        private byte audioCh = 2;

        private ushort videoSeq;
        private ushort audioSeq;
        private uint videoSsrc = (uint)new Random().Next();
        private uint audioSsrc = (uint)new Random().Next();
        private long sessionStartTicks;
        private uint lastVideoRts;
        private bool videoStarted;
        private long audioStartTicks;
        private uint audioNextTs;
        private bool audioStarted;

        public event Action OnClose;

        public RtspSession(int id, TcpClient tcp, RtspServer server)
        {
            this.id = id;
            this.tcp = tcp;
            this.server = server;
            ns = tcp.GetStream();
        }

        public void Start()
        {
            readThread = new Thread(ReadLoop) { IsBackground = true, Name = $"rtsp-{id}" };
            readThread.Start();
        }

        public void Close()
        {
            alive = false;
            playing = false;
            try { tcp.Close(); } catch { }
            OnClose?.Invoke();
        }

        void ReadLoop()
        {
            // Byte-level parser: the client may interleave binary '$' frames (RTCP
            // receiver reports on ch+1, or RTP) between RTSP text requests. Those
            // must be consumed by length, never fed to the text request parser.
            var acc = new List<byte>(4096);
            var buf = new byte[4096];
            try
            {
                while (alive)
                {
                    int n = ns.Read(buf, 0, buf.Length);
                    if (n <= 0) break;
                    for (int k = 0; k < n; k++) acc.Add(buf[k]);

                    while (acc.Count > 0)
                    {
                        if (acc[0] == 0x24)
                        {
                            if (acc.Count < 4) break;
                            int flen = (acc[2] << 8) | acc[3];
                            if (acc.Count < 4 + flen) break;
                            // RTCP / client RTP: drain and ignore.
                            acc.RemoveRange(0, 4 + flen);
                            continue;
                        }

                        int end = IndexOfCrLfCrLf(acc);
                        if (end < 0) break;
                        string req = Encoding.ASCII.GetString(acc.GetRange(0, end + 4).ToArray());
                        acc.RemoveRange(0, end + 4);
                        HandleRequest(req);
                    }
                    if (acc.Count > 65536) acc.Clear(); // runaway garbage guard
                }
            }
            catch { }
            finally { Close(); }
        }

        static int IndexOfCrLfCrLf(List<byte> b)
        {
            for (int i = 0; i + 3 < b.Count; i++)
                if (b[i] == 13 && b[i + 1] == 10 && b[i + 2] == 13 && b[i + 3] == 10) return i;
            return -1;
        }

        void HandleRequest(string req)
        {
            string[] lines = req.Split("\r\n", StringSplitOptions.None);
            if (lines.Length == 0) return;

            string method = lines[0].Split(' ')[0];
            string url = lines[0].Split(' ').ElementAtOrDefault(1) ?? "";
            string cseq = lines.FirstOrDefault(l => l.StartsWith("CSeq:", StringComparison.OrdinalIgnoreCase))
                                  ?.Split(':', 2)[1].Trim() ?? "0";
            string transport = lines.FirstOrDefault(l => l.StartsWith("Transport:", StringComparison.OrdinalIgnoreCase)) ?? "";

            switch (method)
            {
                case "OPTIONS":
                    Reply(cseq, "Public: OPTIONS,DESCRIBE,SETUP,PLAY,TEARDOWN");
                    break;

                case "DESCRIBE":
                    {
                        server.WaitForParameterSets(4000);
                        string sdp = server.BuildSdp();
                        byte[] body = Encoding.ASCII.GetBytes(sdp);
                        Send($"RTSP/1.0 200 OK\r\nCSeq: {cseq}\r\nContent-Type: application/sdp\r\nContent-Length: {body.Length}\r\n\r\n{sdp}");
                        break;
                    }

                case "SETUP":
                    {
                        // Only RTP-over-TCP (interleaved) is implemented. Clients that ask
                        // for UDP first (plain ffmpeg, e.g. HA's HomeKit Bridge) must get
                        // 461 so they retry over TCP; answering with a TCP transport they
                        // didn't request makes ffmpeg abort ("Nonmatching transport").
                        if (!transport.Contains("TCP", StringComparison.OrdinalIgnoreCase)
                            && !transport.Contains("interleaved", StringComparison.OrdinalIgnoreCase))
                        {
                            Console.Error.WriteLine($"[RTSP#{id}] rejecting non-TCP transport: {transport}");
                            Send($"RTSP/1.0 461 Unsupported Transport\r\nCSeq: {cseq}\r\n\r\n");
                            break;
                        }

                        bool isAudio = url.Contains("trackID=1");
                        byte ch = (byte)(isAudio ? 2 : 0);
                        var m = System.Text.RegularExpressions.Regex.Match(transport, @"interleaved=(\d+)-(\d+)");
                        if (m.Success) ch = byte.Parse(m.Groups[1].Value);

                        if (isAudio) audioCh = ch;
                        else videoCh = ch;

                        Reply(cseq,
                            $"Transport: RTP/AVP/TCP;unicast;interleaved={ch}-{ch + 1}",
                            "Session: 1");
                        break;
                    }

                case "PLAY":
                    {
                        string baseUrl = (url ?? "").TrimEnd('/');
                        sessionStartTicks = Environment.TickCount64;
                        Reply(cseq,
                            "Session: 1",
                            $"RTP-Info: url={baseUrl}/trackID=0;seq={videoSeq},url={baseUrl}/trackID=1;seq={audioSeq}");
                        playing = true;
                        Console.Error.WriteLine($"[RTSP#{id}] playing");
                        break;
                    }

                case "TEARDOWN":
                    Reply(cseq, "Session: 1");
                    Close();
                    break;

                default:
                    Send($"RTSP/1.0 501 Not Implemented\r\nCSeq: {cseq}\r\n\r\n");
                    break;
            }
        }

        void Reply(string cseq, params string[] headers)
        {
            var sb = new StringBuilder();
            sb.Append($"RTSP/1.0 200 OK\r\nCSeq: {cseq}\r\n");
            foreach (var h in headers) sb.Append(h + "\r\n");
            sb.Append("\r\n");
            Send(sb.ToString());
        }

        void Send(string s)
        {
            try
            {
                byte[] b = Encoding.ASCII.GetBytes(s);
                lock (ns) { ns.Write(b, 0, b.Length); ns.Flush(); }
            }
            catch { alive = false; }
        }

        public void PushVideo(FrameData f)
        {
            if (!playing) return;

            // f.Timestamp is the camera's raw device clock (a large, arbitrary-origin
            // value, not milliseconds-since-stream-start), so f.Timestamp*90 produces
            // wild jumps into the billions and clients reject/DTS-discontinuity-abort
            // the stream. Use real elapsed wall-clock time since this session started
            // playing instead - matches how PCM/RTP clocks are supposed to behave.
            // Fixed per-frame step instead of arrival time: frames arrive in bursts, and
            // jittery wall-clock stamps gave ffmpeg duplicate DTS / a bogus 40 tbr.
            // Anchored to the session clock, resynced only on >0.5s drift.
            int fps = f.FrameRate is >= 1 and <= 60 ? f.FrameRate : 20;
            uint step = (uint)(90000 / fps);
            uint wall = (uint)((Environment.TickCount64 - sessionStartTicks) * 90);
            uint rts;
            if (!videoStarted) { videoStarted = true; rts = wall; }
            else
            {
                rts = lastVideoRts + step;
                int drift = (int)(wall - rts);
                if (drift > 45000 || drift < -45000) rts = Math.Max(wall, lastVideoRts + 1);
            }
            lastVideoRts = rts;

            RtspServer.ParseNals(f.Payload, VideoCodec.H264, (nalType, nal) =>
            {
                if (nal.Length == 0) return;
                const int mtu = 1400;
                // Per RFC 6184, the marker bit must be set only on the last packet
                // of an access unit (the actual VCL slice), not on every NAL. Setting
                // it on AUD/SPS/PPS too makes receivers treat each as its own access
                // unit, corrupting frame boundary detection downstream.
                bool isLastNalOfAccessUnit = nalType is 1 or 5;

                if (nal.Length <= mtu)
                {
                    SendRtp(videoCh, 96, videoSeq++, rts, videoSsrc, nal, 0, nal.Length, marker: isLastNalOfAccessUnit);
                    return;
                }

                SendH264Fragmented(nal, rts, mtu, isLastNalOfAccessUnit);
            });
        }

        void SendH264Fragmented(byte[] nal, uint rts, int mtu, bool isLastNalOfAccessUnit)
        {
            if (nal.Length == 0) return;
            byte nalHdr = nal[0];
            byte fuInd = (byte)((nalHdr & 0xE0) | 28);
            int offset = 1;
            bool first = true;

            while (offset < nal.Length)
            {
                int chunk = Math.Min(mtu - 2, nal.Length - offset);
                bool last = offset + chunk >= nal.Length;

                byte fuHdr = (byte)(nalHdr & 0x1F);
                if (first) fuHdr |= 0x80;
                if (last) fuHdr |= 0x40;

                var frag = new byte[2 + chunk];
                frag[0] = fuInd;
                frag[1] = fuHdr;
                Array.Copy(nal, offset, frag, 2, chunk);

                SendRtp(videoCh, 96, videoSeq++, rts, videoSsrc, frag, 0, frag.Length, marker: last && isLastNalOfAccessUnit);
                offset += chunk;
                first = false;
            }
        }

        public void PushAudio(FrameData f)
        {
            if (!playing) return;

            // Same session wall-clock baseline as video, on the 8 kHz audio clock.
            // After the first chunk the timestamp advances by samples sent (PCMA is
            // 1 byte/sample); resync forward only if we fall >0.5s behind wall clock.
            long nowTicks = Environment.TickCount64;
            uint wall = (uint)((nowTicks - sessionStartTicks) * 8);
            if (!audioStarted)
            {
                audioStarted = true;
                audioStartTicks = nowTicks;
                audioNextTs = wall;
            }
            else if ((int)(wall - audioNextTs) > 4000)
            {
                audioNextTs = wall;
            }
            uint rts = audioNextTs;
            const int chunkSize = 160;
            for (int off = 0; off < f.Payload.Length; off += chunkSize)
            {
                int len = Math.Min(chunkSize, f.Payload.Length - off);
                SendRtp(audioCh, 8, audioSeq++, rts, audioSsrc, f.Payload, off, len, marker: false);
                rts += (uint)len;
            }
            audioNextTs = rts;
        }

        void SendRtp(byte channel, byte pt, ushort seq, uint ts, uint ssrc,
                     byte[] payload, int offset, int length, bool marker)
        {
            var rtp = new byte[12 + length];
            rtp[0] = 0x80;
            rtp[1] = (byte)((marker ? 0x80 : 0) | (pt & 0x7F));
            rtp[2] = (byte)(seq >> 8);
            rtp[3] = (byte)seq;
            rtp[4] = (byte)(ts >> 24);
            rtp[5] = (byte)(ts >> 16);
            rtp[6] = (byte)(ts >> 8);
            rtp[7] = (byte)ts;
            rtp[8] = (byte)(ssrc >> 24);
            rtp[9] = (byte)(ssrc >> 16);
            rtp[10] = (byte)(ssrc >> 8);
            rtp[11] = (byte)ssrc;
            Array.Copy(payload, offset, rtp, 12, length);

            var frame = new byte[4 + rtp.Length];
            frame[0] = 0x24;
            frame[1] = channel;
            frame[2] = (byte)(rtp.Length >> 8);
            frame[3] = (byte)rtp.Length;
            Array.Copy(rtp, 0, frame, 4, rtp.Length);

            try { lock (ns) { ns.Write(frame, 0, frame.Length); ns.Flush(); } }
            catch { alive = false; }
        }
    }
}
