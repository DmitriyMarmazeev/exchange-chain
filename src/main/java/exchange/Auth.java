package exchange;
import java.security.*;
import java.time.Duration;
import java.util.*;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.PBEKeySpec;
import org.springframework.context.annotation.Profile;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
@RestController @Profile("auth")
class Auth {
    private final Bus bus;
    private final StringRedisTemplate tokens;
    private final SecureRandom random=new SecureRandom();
    Auth(Bus bus,StringRedisTemplate tokens){this.bus=bus;this.tokens=tokens;}
    byte[] bytes(int n){byte[] buf=new byte[n];random.nextBytes(buf);return buf;}
    String hash(String password,String salt) throws GeneralSecurityException {
        var spec=new PBEKeySpec(password.toCharArray(),Base64.getDecoder().decode(salt),210000,256);
        try{return Base64.getEncoder().encodeToString(SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256").generateSecret(spec).getEncoded());}finally{spec.clearPassword();}
    }
    void validate(Credentials c){
        if(c.name()==null || !c.name().matches("[a-zA-Z0-9_-]{2,48}") || c.password()==null || c.password().length()<10 || c.password().length()>256)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Invalid account name or password length");
    }
    @PostMapping("/auth/register") @ResponseStatus(HttpStatus.CREATED)
    public void register(@RequestBody Credentials c) throws Exception {
        validate(c);String salt=Base64.getEncoder().encodeToString(bytes(16));
        if(bus.db.update("insert into accounts values (?,?,?) on conflict do nothing",c.name(),salt,hash(c.password(),salt))==0)
            throw new ResponseStatusException(HttpStatus.CONFLICT);
    }
    @PostMapping("/auth/login")
    public Map<String,String> login(@RequestBody Credentials c) throws Exception {
        validate(c);var rows=bus.db.queryForList("select salt,hash from accounts where name=?",c.name());
        if(rows.isEmpty() || !MessageDigest.isEqual(Base64.getDecoder().decode(hash(c.password(),(String)rows.getFirst().get("salt"))),Base64.getDecoder().decode((String)rows.getFirst().get("hash"))))
            throw new ResponseStatusException(HttpStatus.UNAUTHORIZED);
        String token=Base64.getUrlEncoder().withoutPadding().encodeToString(bytes(32));
        tokens.opsForValue().set("token:"+token,c.name(),Duration.ofHours(6));return Map.of("token",token);
    }
}
