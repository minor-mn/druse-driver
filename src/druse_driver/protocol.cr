module DruseDriver
  module Protocol
    def self.write_command(io : IO, args : Array(String)) : Nil
      io << '*' << args.size << "\r\n"
      args.each do |arg|
        io << '$' << arg.bytesize << "\r\n"
        io.write(arg.to_slice)
        io << "\r\n"
      end
      io.flush
    end

    def self.read_reply(io : IO) : Reply
      prefix = io.read_byte
      raise IO::EOFError.new("redis connection closed") unless prefix

      case prefix.chr
      when '+'
        read_line(io)
      when '-'
        raise Error.new("redis error: #{read_line(io)}")
      when ':'
        read_line(io).to_i64
      when '$'
        length = read_line(io).to_i
        return nil if length < 0

        bytes = Bytes.new(length)
        io.read_fully(bytes)
        crlf = uninitialized UInt8[2]
        io.read_fully(crlf.to_slice)
        String.new(bytes)
      when '*'
        count = read_line(io).to_i
        return [] of Reply if count < 0

        values = Array(Reply).new(count)
        count.times { values << read_reply(io) }
        values
      else
        raise Error.new("invalid redis reply prefix: #{prefix.chr}")
      end
    end

    private def self.read_line(io : IO) : String
      line = io.gets
      raise IO::EOFError.new("redis connection closed") unless line
      line.chomp
    end
  end
end
