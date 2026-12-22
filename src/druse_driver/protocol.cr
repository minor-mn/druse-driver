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

    # Raises `ServerError` for error replies. The whole reply, including any
    # remaining array elements, is consumed first so *io* stays in sync.
    def self.read_reply(io : IO) : Reply
      prefix = io.read_byte
      raise IO::EOFError.new("redis connection closed") unless prefix

      case prefix.chr
      when '+'
        read_line(io)
      when '-'
        raise ServerError.new("redis error: #{read_line(io)}")
      when ':'
        line = read_line(io)
        line.to_i64? || raise Error.new("invalid redis integer: #{line}")
      when '$'
        length = read_length(io)
        return nil if length < 0

        bytes = Bytes.new(length)
        io.read_fully(bytes)
        crlf = uninitialized UInt8[2]
        io.read_fully(crlf.to_slice)
        String.new(bytes)
      when '*'
        count = read_length(io)
        return [] of Reply if count < 0

        values = Array(Reply).new(count)
        error : ServerError? = nil
        count.times do
          values << read_reply(io)
        rescue ex : ServerError
          error ||= ex
        end
        raise error if error
        values
      else
        raise Error.new("invalid redis reply prefix: #{prefix.chr}")
      end
    end

    private def self.read_length(io : IO) : Int32
      line = read_line(io)
      line.to_i? || raise Error.new("invalid redis reply length: #{line}")
    end

    private def self.read_line(io : IO) : String
      line = io.gets
      raise IO::EOFError.new("redis connection closed") unless line
      line.chomp
    end
  end
end
